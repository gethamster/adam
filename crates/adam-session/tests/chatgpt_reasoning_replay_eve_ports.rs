//! Port of eve's `public/models/openai/chatgpt/model.integration.test.ts`'s "preserves all
//! summaries and encrypted reasoning through a tool and durable history".
//!
//! Placed in `adam-session` rather than `adam-model` (where the rest of the ChatGPT/Codex port
//! lives) because it needs [`create_durable_session_state`]/[`read_durable_session`]
//! (`adam-session`), which sits above [`adam_harness::ToolLoopHarness`] (`adam-harness`), which
//! sits above [`CodexModel`] (`adam-model`) in the crate DAG (`xtask/src/main.rs`'s
//! `HARNESS_FORBIDDEN`/`SESSION_FORBIDDEN` lists forbid depending the other way). eve's own test
//! imports `#harness/tool-loop.js` and `#execution/durable-session-store.js` side by side because
//! JS has no such enforced layering; this is a location difference from eve, not a behavior
//! difference.
//!
//! eve's final `expect(warnings).not.toHaveBeenCalled()` (a `process.emitWarning` spy) has no
//! adam equivalent API and is dropped: the reasoning/tool/durable-history fidelity this test
//! exists for is fully covered by the rest of the assertions.
//!
//! Porting this test surfaced a real gap it was meant to catch: adam's Responses SSE parser
//! (`adam-model`'s `openai_responses.rs`) merged every `reasoning_summary_text.delta` for one
//! reasoning item into a single [`adam_protocol::AssistantContentPart::Reasoning`], instead of
//! giving each `summary_index` its own part the way the AI SDK's OpenAI Responses provider does
//! (and the way [`adam_model::providers::openai_responses::build_input`]'s own
//! `groups_summaries_by_reasoning_item_and_preserves_encrypted_only_items` unit test already
//! assumed on the request-building side). Fixed in `openai_responses.rs`'s `handle_event`, with a
//! unit-level regression test alongside it.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::BoxFuture;
use adam_definitions::agent::ModelRouting;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::ToolOutcome;
use adam_harness::{
    CompactionConfig, HarnessSession, HarnessToolDefinition, HarnessToolMap, ResolveModelFn,
    SessionAgent, SessionToolDefinition, StepInput, ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_model::model_auth::chatgpt::CodexModel;
use adam_model::model_auth::protocol::{CredentialKind, DevelopmentModelCredential};
use adam_model::model_auth::transport::{ModelAuth, ModelCredentialSource};
use adam_model::{ModelResult, SharedModel};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage, RunMode,
    UserContent,
};
use adam_session::durable_session_store::{
    DurableSessionState, create_durable_session_state, read_durable_session,
};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const CODEX_ENDPOINT_PATH: &str = "/backend-api/codex/responses";

struct FakeSource;

impl ModelCredentialSource for FakeSource {
    fn resolve<'a>(
        &'a self,
        _rejected: Option<&'a str>,
        _abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async move {
            Ok(DevelopmentModelCredential {
                kind: CredentialKind::Oauth,
                token: "test-token".into(),
                team_id: None,
                team_name: None,
                account_id: None,
                account_label: None,
            })
        })
    }
    fn retry_unauthorized(&self, _credential: &DevelopmentModelCredential) -> bool {
        true
    }
}

fn object(value: JsonValue) -> JsonObject {
    value.as_object().cloned().unwrap()
}

/// eve's `reasoningAndToolEvents()`: a reasoning item with two summary-text deltas, then a
/// `get_invoice` function call.
fn reasoning_and_tool_response() -> ResponseTemplate {
    let body = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_1\",\"encrypted_content\":null}}\n\n",
        "data: {\"type\":\"response.reasoning_summary_part.added\",\"item_id\":\"rs_1\",\"summary_index\":0}\n\n",
        "data: {\"type\":\"response.reasoning_summary_text.delta\",\"item_id\":\"rs_1\",\"summary_index\":0,\"delta\":\"Checking invoice fields.\"}\n\n",
        "data: {\"type\":\"response.reasoning_summary_part.done\",\"item_id\":\"rs_1\",\"summary_index\":0}\n\n",
        "data: {\"type\":\"response.reasoning_summary_part.added\",\"item_id\":\"rs_1\",\"summary_index\":1}\n\n",
        "data: {\"type\":\"response.reasoning_summary_text.delta\",\"item_id\":\"rs_1\",\"summary_index\":1,\"delta\":\"Reading the total.\"}\n\n",
        "data: {\"type\":\"response.reasoning_summary_part.done\",\"item_id\":\"rs_1\",\"summary_index\":1}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_1\",\"encrypted_content\":\"encrypted-reasoning\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"get_invoice\",\"arguments\":\"\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"output_index\":1,\"delta\":\"{}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"get_invoice\",\"arguments\":\"{}\",\"status\":\"completed\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"created_at\":0,\"model\":\"gpt-5.6-luna\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":10}}}\n\n",
    );
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(body)
}

/// eve's `answerEvents()`.
fn answer_response() -> ResponseTemplate {
    let body = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[]}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"delta\":\"The total is 42.\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[]}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_2\",\"created_at\":0,\"model\":\"gpt-5.6-luna\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":5}}}\n\n",
    );
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(body)
}

/// eve: `requests.length === 1 ? reasoningAndToolEvents() : answerEvents()`.
struct ReasoningThenAnswer(AtomicUsize);

impl Respond for ReasoningThenAnswer {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            reasoning_and_tool_response()
        } else {
            answer_response()
        }
    }
}

fn model_reference() -> RuntimeModelReference {
    RuntimeModelReference {
        model: CompiledRuntimeModelReference {
            id: "chatgpt-reasoning-test".into(),
            routing: ModelRouting::External {
                provider: "chatgpt".into(),
            },
            context_window_tokens: None,
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        },
        reasoning: None,
    }
}

fn resolve_model(model: CodexModel) -> ResolveModelFn {
    let model: SharedModel = Arc::new(model);
    Arc::new(move |_reference, _instance| {
        let model = model.clone();
        Box::pin(async move { Ok(model) })
    })
}

fn session(session_id: &str, history: Vec<ModelMessage>) -> HarnessSession {
    HarnessSession {
        agent: SessionAgent {
            system: "Check the invoice.".into(),
            model_reference: Some(model_reference()),
            reasoning: Some(adam_definitions::agent::Reasoning::Medium),
            tools: vec![SessionToolDefinition {
                name: "get_invoice".into(),
                description: "Read the invoice.".into(),
                input_schema: Some(object(json!({ "type": "object", "properties": {} }))),
                ..SessionToolDefinition::default()
            }],
            ..SessionAgent::default()
        },
        compaction: CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..CompactionConfig::default()
        },
        continuation_token: format!("http:{session_id}"),
        history: history.into(),
        session_id: session_id.into(),
        ..HarnessSession::default()
    }
}

fn reasoning_parts(history: &[ModelMessage]) -> Vec<&AssistantContentPart> {
    history
        .iter()
        .flat_map(|message| match message {
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => parts
                .iter()
                .filter(|part| matches!(part, AssistantContentPart::Reasoning { .. }))
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}

fn openai_option<'a>(provider_options: &'a Option<JsonObject>, key: &str) -> Option<&'a JsonValue> {
    provider_options.as_ref()?.get("openai")?.get(key)
}

fn reasoning_items(body: &JsonValue) -> Vec<JsonValue> {
    body["input"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|item| item["type"] == "reasoning")
        .collect()
}

/// eve: "preserves all summaries and encrypted reasoning through a tool and durable history".
#[tokio::test]
async fn preserves_all_summaries_and_encrypted_reasoning_through_a_tool_and_durable_history() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(CODEX_ENDPOINT_PATH))
        .respond_with(ReasoningThenAnswer(AtomicUsize::new(0)))
        .mount(&server)
        .await;

    let model = CodexModel::new("gpt-5.6-luna")
        .unwrap()
        .with_endpoint(format!("{}{CODEX_ENDPOINT_PATH}", server.uri()))
        .with_auth(ModelAuth::Source(Arc::new(FakeSource)));

    let execute_calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&execute_calls);
    let mut get_invoice = HarnessToolDefinition::new(
        "get_invoice",
        "Read the invoice.",
        object(json!({ "type": "object", "properties": {} })),
    );
    get_invoice.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(
                    json!({ "id": "invoice-1", "total": 42 }),
                ))
            }
        },
    ));
    let mut tools = HarnessToolMap::new();
    tools.insert("get_invoice".into(), get_invoice);

    let config = ToolLoopHarnessConfig::new(RunMode::Conversation, tools, resolve_model(model));
    let harness = ToolLoopHarness::new(config);

    let first = harness
        .run_step(
            session("chatgpt-reasoning-test", Vec::new()),
            Some(StepInput {
                message: Some(UserContent::text("Check the invoice total.")),
                ..StepInput::default()
            }),
        )
        .await
        .expect("first step");
    assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
    assert!(first.next.is_continue(), "{:?}", first.next);

    // eve: `createDurableSessionState` then `JSON.parse(JSON.stringify(...))`.
    let durable_state = create_durable_session_state(&first.session);
    let durable_state: DurableSessionState = serde_json::from_value(
        serde_json::to_value(&durable_state).expect("serializable durable state"),
    )
    .expect("round-tripped durable state");
    let durable = read_durable_session(&durable_state).expect("read the embedded checkpoint");

    let reasoning = reasoning_parts(&durable.history);
    assert_eq!(reasoning.len(), 2, "{:?}", durable.history);
    let AssistantContentPart::Reasoning {
        text: first_text,
        provider_options: first_options,
    } = reasoning[0]
    else {
        panic!("expected a reasoning part");
    };
    assert_eq!(first_text, "Checking invoice fields.");
    assert_eq!(openai_option(first_options, "itemId"), Some(&json!("rs_1")));
    let AssistantContentPart::Reasoning {
        text: second_text,
        provider_options: second_options,
    } = reasoning[1]
    else {
        panic!("expected a reasoning part");
    };
    assert_eq!(second_text, "Reading the total.");
    assert_eq!(
        openai_option(second_options, "itemId"),
        Some(&json!("rs_1"))
    );
    assert_eq!(
        openai_option(second_options, "reasoningEncryptedContent"),
        Some(&json!("encrypted-reasoning"))
    );

    // eve: `first.next({ ...first.session, history })`.
    let resumed = HarnessSession {
        history: durable.history.clone(),
        ..first.session
    };
    let second = harness.run_step(resumed, None).await.expect("second step");
    assert!(second.next.is_park(), "{:?}", second.next);
    assert!(
        serde_json::to_string(&second.session.history)
            .unwrap()
            .contains("The total is 42.")
    );

    let received = server.received_requests().await.unwrap();
    assert_eq!(received.len(), 2);
    let second_request: JsonValue = serde_json::from_slice(&received[1].body).unwrap();
    let input = second_request["input"].as_array().expect("input array");
    assert!(
        input.iter().any(|item| item["type"] == "reasoning"
            && item["encrypted_content"] == "encrypted-reasoning"
            && item["summary"]
                == json!([
                    { "type": "summary_text", "text": "Checking invoice fields." },
                    { "type": "summary_text", "text": "Reading the total." },
                ])),
        "{input:?}"
    );
    assert!(
        input.iter().any(|item| item["type"] == "function_call"
            && item["call_id"] == "call_1"
            && item["name"] == "get_invoice"
            && item["arguments"] == "{}"),
        "{input:?}"
    );
    assert!(
        input
            .iter()
            .any(|item| item["type"] == "function_call_output"
                && item["call_id"] == "call_1"
                && item["output"]
                    .as_str()
                    .is_some_and(|output| output.contains("invoice-1"))),
        "{input:?}"
    );

    // eve: a plain `JSON.parse(JSON.stringify(second.session.history))` before the followup turn.
    let followup_history: Vec<ModelMessage> = serde_json::from_value(
        serde_json::to_value(&second.session.history).expect("serializable history"),
    )
    .expect("round-tripped history");
    let followup_session = HarnessSession {
        history: followup_history.into(),
        ..second.session
    };
    let followup = harness
        .run_step(
            followup_session,
            Some(StepInput {
                message: Some(UserContent::text("Confirm the total.")),
                ..StepInput::default()
            }),
        )
        .await
        .expect("followup step");
    assert!(followup.next.is_park(), "{:?}", followup.next);

    let received = server.received_requests().await.unwrap();
    assert_eq!(received.len(), 3);
    let third_request: JsonValue = serde_json::from_slice(&received[2].body).unwrap();
    assert_eq!(
        reasoning_items(&third_request),
        reasoning_items(&second_request),
        "durable replay of the reasoning items must be byte-for-byte identical"
    );

    for request in &received {
        let body: JsonValue = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["store"], json!(false));
        assert!(
            body["include"]
                .as_array()
                .is_some_and(|include| include.contains(&json!("reasoning.encrypted_content")))
        );
        let input = body["input"].as_array().cloned().unwrap_or_default();
        assert!(input.iter().all(|item| item.get("id").is_none()));
        assert!(input.iter().all(|item| item["type"] != "item_reference"));
    }
}
