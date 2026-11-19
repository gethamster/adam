//! Verified wrappers must survive approval coordination and still reach non-approval resolvers.
use adam_harness::approval_delivery_coordinator::coordinate_approval_delivery;
use adam_harness::hitl::pending_input_resolution::ResolutionOutcome;
use adam_harness::input_requests::resolve_pending_input;
use adam_harness::pending_input_batches::{append_pending_input_batch, get_pending_input_batches};
use adam_harness::session_limit_continuation::create_session_limit_continuation_request;
use adam_harness::session_usage_limits::SessionUsageLimitViolation;
use adam_harness::types::{HarnessSession, HarnessToolMap};
use adam_protocol::{
    AttributedInputResponse, InputRequest, InputResponse, SessionAuthContext, StepInput,
};
use serde_json::json;

fn actor() -> SessionAuthContext {
    SessionAuthContext {
        authenticator: "verified-fixture".into(),
        issuer: Some("https://issuer.test".into()),
        principal_id: "alice".into(),
        principal_type: "user".into(),
        attributes: Default::default(),
        subject: None,
    }
}
fn response(id: &str, option: &str) -> InputResponse {
    InputResponse {
        request_id: id.into(),
        option_id: Some(option.into()),
        text: Some("original answer".into()),
    }
}
fn request(id: &str, kind: &str, tool: &str) -> InputRequest {
    serde_json::from_value(json!({
        "action":{"callId":format!("call-{id}"),"input":{},"kind":"tool-call","toolName":tool},
        "kind":kind,"allowFreeform":true,"prompt":"Choose","requestId":id,
        "options":[{"id":"cancel","label":"Cancel"},{"id":"yes","label":"Yes"}]
    }))
    .unwrap()
}

async fn settled_session() -> HarnessSession {
    let pending = append_pending_input_batch(
        &HarnessSession {
            session_id: "mixed-input".into(),
            ..Default::default()
        },
        None,
        None,
        vec![request("settled", "tool-approval", "gate")],
        None,
        vec![serde_json::from_value(json!({
            "role":"assistant","content":[
                {"type":"tool-call","toolCallId":"call-settled","toolName":"gate","input":{}},
                {"type":"tool-approval-request","approvalId":"settled","toolCallId":"call-settled"}
            ]
        })).unwrap()],
    );
    let first = coordinate_approval_delivery(
        1,
        &pending,
        Some(&StepInput {
            attributed_input_responses: Some(vec![AttributedInputResponse {
                source_delivery_id: None,
                auth: Some(actor()),
                response: response("settled", "cancel"),
            }]),
            ..Default::default()
        }),
        &HarnessToolMap::new(),
    )
    .await
    .unwrap();
    let resolved = resolve_pending_input(
        false,
        None,
        None,
        None,
        false,
        &first.session,
        first.step_input.as_ref(),
    )
    .unwrap();
    assert_eq!(resolved.outcome, ResolutionOutcome::Resolved);
    assert!(get_pending_input_batches(resolved.session.state.as_ref()).is_empty());
    resolved.session.with_history(resolved.messages)
}

#[tokio::test]
async fn settled_approval_replay_does_not_hide_an_attributed_question_answer() {
    resolve_sibling(false).await;
}

#[tokio::test]
async fn settled_approval_replay_does_not_hide_an_attributed_session_limit_answer() {
    resolve_sibling(true).await;
}

async fn resolve_sibling(limit: bool) {
    for auth in [Some(actor()), None] {
        let session = settled_session().await;
        let request = if limit {
            create_session_limit_continuation_request(
                &session.session_id,
                0,
                &SessionUsageLimitViolation::Input {
                    limit: 10,
                    used_tokens: 11,
                },
            )
        } else {
            request("question", "question", "ask_question")
        };
        let answer = response(&request.request_id, if limit { "continue" } else { "yes" });
        let messages = if limit {
            Vec::new()
        } else {
            question_messages()
        };
        let pending =
            append_pending_input_batch(&session, None, None, vec![request], None, messages);
        let cold: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&pending).unwrap()).unwrap();
        let delivery = StepInput {
            input_responses: Some(vec![response("settled", "cancel")]),
            attributed_input_responses: Some(vec![AttributedInputResponse {
                source_delivery_id: None,
                auth,
                response: answer,
            }]),
            ..Default::default()
        };
        let coordinated =
            coordinate_approval_delivery(2, &cold, Some(&delivery), &HarnessToolMap::new())
                .await
                .unwrap();
        let resolved = resolve_pending_input(
            false,
            None,
            None,
            None,
            false,
            &coordinated.session,
            coordinated.step_input.as_ref(),
        )
        .unwrap();
        assert_eq!(
            resolved.outcome,
            ResolutionOutcome::Resolved,
            "the actual harness resolver must see the surviving non-approval answer"
        );
        assert!(get_pending_input_batches(resolved.session.state.as_ref()).is_empty());
        if limit {
            assert_eq!(resolved.limit_continuation, Some(true));
        } else {
            let messages = serde_json::to_value(&resolved.messages)
                .unwrap()
                .to_string();
            assert!(messages.contains("original answer"));
            assert!(messages.contains("answered"));
        }
    }
}

fn question_messages() -> Vec<adam_protocol::ModelMessage> {
    vec![serde_json::from_value(json!({
        "role":"assistant", "content":[
            {"type":"tool-call","toolCallId":"call-question","toolName":"ask_question","input":{}}
        ]
    })).unwrap()]
}

#[derive(Default)]
struct Model(parking_lot::Mutex<Vec<adam_model::ModelRequest>>);
impl adam_model::LanguageModel for Model {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "test"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        request: adam_model::ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::ModelStream>> {
        self.0.lock().push(request);
        Box::pin(async {
            Ok(Box::pin(futures::stream::iter([
                Ok(adam_model::ModelStreamPart::TextStart {
                    id: "answer".into(),
                    provider_metadata: None,
                }),
                Ok(adam_model::ModelStreamPart::TextDelta {
                    id: "answer".into(),
                    delta: "Recorded.".into(),
                }),
                Ok(adam_model::ModelStreamPart::TextEnd {
                    id: "answer".into(),
                    provider_metadata: None,
                }),
                Ok(adam_model::ModelStreamPart::Finish {
                    finish_reason: adam_model::FinishReason::Stop,
                    usage: Default::default(),
                    provider_metadata: None,
                }),
            ])) as adam_model::ModelStream)
        })
    }
}

#[tokio::test]
async fn the_actual_harness_delivers_the_attributed_question_answer_to_the_next_model_call() {
    use adam_harness::tool_loop::ToolLoopHarness;
    use adam_harness::types::ToolLoopHarnessConfig;
    use std::sync::Arc;
    let mut session = settled_session().await;
    session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
        model: adam_compiler::manifest::CompiledRuntimeModelReference {
            id: "test".into(),
            routing: adam_definitions::agent::ModelRouting::External {
                provider: "fixture".into(),
            },
            context_window_tokens: Some(100_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        },
        reasoning: None,
    });
    session.compaction.threshold = 100_000;
    let pending = append_pending_input_batch(
        &session,
        None,
        None,
        vec![request("question", "question", "ask_question")],
        None,
        question_messages(),
    );
    let cold: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&pending).unwrap()).unwrap();
    let model = Arc::new(Model::default());
    let shared: adam_model::SharedModel = model.clone();
    let mut config = ToolLoopHarnessConfig::new(
        adam_protocol::RunMode::Conversation,
        HarnessToolMap::new(),
        Arc::new(move |_, _| {
            let model = shared.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    config.deployment_host = None;
    let result = ToolLoopHarness::new(config)
        .run_step(
            cold,
            Some(StepInput {
                input_responses: Some(vec![response("settled", "cancel")]),
                attributed_input_responses: Some(vec![AttributedInputResponse {
                    source_delivery_id: None,
                    auth: Some(actor()),
                    response: InputResponse {
                        text: Some("Alice chose yes".into()),
                        ..response("question", "yes")
                    },
                }]),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(
        get_pending_input_batches(result.session.state.as_ref()).is_empty(),
        "the surviving question must resolve, rather than park"
    );
    let calls = model.0.lock();
    assert_eq!(
        calls.len(),
        1,
        "the answered question must reach the next model call"
    );
    let question_result = calls[0]
        .messages
        .iter()
        .find_map(|message| {
            let adam_protocol::ModelMessage::Tool { content, .. } = message else {
                return None;
            };
            content.iter().find_map(|part| match part {
                adam_protocol::ToolContentPart::ToolResult {
                    tool_call_id,
                    output: adam_protocol::ToolResultOutput::Json { value },
                    ..
                } if tool_call_id == "call-question" => Some(value),
                _ => None,
            })
        })
        .expect("the resumed ask_question result reaches the model");
    assert_eq!(
        question_result,
        &json!({"status":"answered","optionId":"yes","text":"Alice chose yes"})
    );
}
