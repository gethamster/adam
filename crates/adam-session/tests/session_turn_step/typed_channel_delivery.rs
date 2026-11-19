//! Actual defined-channel wrapper, Session attribution, and next provider request.
use super::*;
use adam_channel::{ChannelContext, ChannelDefinition, ChannelDeliveryReplacement, define_channel};
use adam_model::mock::{MockModel, MockModelResponse};
use adam_protocol::UserContent;

const MODES: [&str; 3] = [
    "typed-public-keep",
    "typed-public-drop",
    "typed-public-replace",
];

fn defined(kind: &'static str) -> adam_channel::compiled_channel::Channel {
    define_channel(
        ChannelDefinition::<()>::new(Vec::new())
            .kind_hint(kind)
            .state(json!({"count":0}))
            .deliver(move |payload, channel: ChannelContext<()>| async move {
                assert_eq!(payload.state.as_ref().unwrap()["increment"], 2);
                channel.state.lock().insert("count".into(), json!(2));
                match kind {
                    "typed-public-keep" => Ok(None),
                    "typed-public-drop" => Ok(Some(ChannelDeliveryReplacement::default())),
                    "typed-public-replace" => Ok(Some(ChannelDeliveryReplacement {
                        message: Some(UserContent::text("Transformed delivered display")),
                        ..payload.into_replacement()
                    })),
                    _ => unreachable!(),
                }
            }),
    )
}

pub(super) fn register_adapters() {
    raw_channel_answer::register_adapters();
    for kind in MODES {
        adam_runtime::compiled_agent_cache::register_framework_adapter(
            defined(kind).adapter.clone(),
        );
    }
}

#[tokio::test]
async fn typed_channel_delivery_preserves_or_drops_input_before_the_actual_next_provider_request() {
    for kind in MODES {
        let prompts = Arc::new(Mutex::new(Vec::new()));
        let seen = prompts.clone();
        let model = Arc::new(MockModel::respond(move |request| {
            seen.lock().push(request.messages.clone());
            MockModelResponse::from("A completed reply")
        }));
        let context = serialized_context_with_channel(defined(kind).adapter.clone()).await;
        let mut step = Step::new(
            context,
            durable_state(&HarnessSession {
                session_id: "parent-session".into(),
                ..stub_session()
            }),
            script_call(move |mut call| {
                let model = model.clone();
                async move {
                    assert_ne!(
                        kind, "typed-public-drop",
                        "empty replacement must not admit a new provider call"
                    );
                    let delivered = call.input.as_ref().unwrap();
                    assert_eq!(delivered.message_auth, Some(Some(original_auth())));
                    assert_eq!(delivered.input_text.as_deref(), Some("yes"));
                    assert_eq!(
                        delivered.client_context,
                        Some(vec!["Turn-only typed context".into()])
                    );
                    let answers = delivered.attributed_input_responses.as_ref().unwrap();
                    assert_eq!(answers.len(), 1);
                    assert_eq!(answers[0].auth, Some(original_auth()));
                    assert_eq!(
                        answers[0].source_delivery_id.as_deref(),
                        Some("channel:typed-native-delivery")
                    );
                    assert_eq!(answers[0].response.request_id, "typed-question");
                    assert!(
                        delivered.native_approval_receipts.is_empty(),
                        "public delivery metadata cannot create receipt authority"
                    );
                    call.session.agent.model_reference =
                        Some(adam_context::keys::RuntimeModelReference {
                            model: adam_compiler::manifest::CompiledRuntimeModelReference {
                                id: "mock/typed-delivery".into(),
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
                    adam_harness::ToolLoopHarness::new(config)
                        .run_step(call.session, call.input)
                        .await
                        .map_err(|error| Box::new(error) as BoxError)
                }
            }),
        );
        step.input = Some(deliver(json!({
            "auth": original_auth(),
            "deliveryMetadata":[{"channelKind":kind,"channelName":kind,"deliveryId":"typed-native-delivery","payloadIndex":0}],
            "payloads":[{
                "message":"Original delivered display",
                "inputResponses":[{"requestId":"typed-question","optionId":"yes"}],
                "context":["Saved typed context"],
                "__eveInputText":"yes", "__eveClientContext":["Turn-only typed context"],
                "state":{"increment":2}
            }]
        })));
        let result = turn_step(step).await.unwrap();
        let prompts = prompts.lock();
        if kind == "typed-public-drop" {
            assert!(prompts.is_empty());
            let history = history_json(&result.fields.session_state).to_string();
            assert!(!history.contains("Original delivered display"));
            assert!(!history.contains("Turn-only typed context"));
        } else {
            assert_eq!(prompts.len(), 1);
            let prompt = prompts[0]
                .iter()
                .map(|message| message.text.as_str())
                .collect::<Vec<_>>()
                .join("\n");
            let display = if kind == "typed-public-replace" {
                "Transformed delivered display"
            } else {
                "Original delivered display"
            };
            assert_eq!(prompt.matches(display).count(), 1);
            assert!(prompt.contains("Saved typed context"));
            assert!(prompt.contains("Turn-only typed context"));
            let history = history_json(&result.fields.session_state).to_string();
            assert_eq!(history.matches(display).count(), 1);
            assert!(
                !history.contains("Turn-only typed context"),
                "client context remains ephemeral"
            );
        }
    }
}

#[path = "raw_channel_answer.rs"]
mod raw_channel_answer;
