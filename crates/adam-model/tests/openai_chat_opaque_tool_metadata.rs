//! Google OpenAI-compatible thought signatures must be replayed unchanged.
//! Primary wire source: https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures
use adam_model::providers::OpenAiChatModel;
use adam_model::{GeneratedPart, LanguageModel, ModelRequest};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, ModelMessage, ToolContentPart, ToolResultOutput,
};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn response(events: Vec<Value>) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(
        events
            .iter()
            .map(|e| format!("data: {e}\n\n"))
            .collect::<String>()
            + "data: [DONE]\n\n",
        "text/event-stream",
    )
}

#[tokio::test]
async fn opaque_signature_survives_collection_storage_and_second_http_turn() {
    let server = MockServer::start().await;
    let extra = json!({"google":{"thought_signature":"opaque+/=","future":{"zero":0,"empty":"","array":[false,null]}},"unknown":[1,2]});
    Mock::given(method("POST")).respond_with(response(vec![
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"signed","function":{"name":"lookup","arguments":"{"}}]}}]}),
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"extra_content":extra,"function":{"arguments":"}"}},{"index":1,"id":"unsigned","function":{"name":"lookup","arguments":"{}"}}]}}]}),
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":""}}]},"finish_reason":"tool_calls"}]}),
    ])).up_to_n_times(1).mount(&server).await;
    let model = OpenAiChatModel::new("google/gemini-4-argon", "fixture")
        .with_provider("tuara", "tuara")
        .with_base_url(server.uri());
    let result = model
        .generate(ModelRequest::new(vec![ModelMessage::user_text("lookup")]))
        .await
        .unwrap();
    let mut history = Vec::new();
    for call in &result.content {
        if let GeneratedPart::ToolCall {
            tool_call_id,
            tool_name,
            input,
            provider_metadata,
            ..
        } = call
        {
            if tool_call_id == "signed" {
                assert_eq!(
                    provider_metadata.as_ref().unwrap()["openaiChat"]["extraContent"],
                    extra
                );
            } else {
                assert!(provider_metadata.is_none());
            }
            history.push(AssistantContentPart::ToolCall {
                tool_call_id: tool_call_id.clone(),
                tool_name: tool_name.clone(),
                input: input.clone(),
                provider_executed: None,
                provider_options: provider_metadata.clone(),
            });
        }
    }
    let assistant = ModelMessage::Assistant {
        content: AssistantMessageContent::Parts(history),
        provider_options: None,
    };
    let stored = serde_json::to_vec(&assistant).unwrap();
    let restored: ModelMessage = serde_json::from_slice(&stored).unwrap();
    Mock::given(method("POST"))
        .respond_with(response(vec![
            json!({"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}]}),
        ]))
        .mount(&server)
        .await;
    let mut messages = vec![ModelMessage::user_text("lookup"), restored];
    messages.push(ModelMessage::Tool {
        content: vec![
            ToolContentPart::ToolResult {
                tool_call_id: "signed".into(),
                tool_name: "lookup".into(),
                output: ToolResultOutput::Json {
                    value: json!({"ok":true}),
                },
                provider_options: None,
            },
            ToolContentPart::ToolResult {
                tool_call_id: "unsigned".into(),
                tool_name: "lookup".into(),
                output: ToolResultOutput::Text { value: "ok".into() },
                provider_options: None,
            },
        ],
        provider_options: None,
    });
    assert_eq!(
        model
            .generate(ModelRequest::new(messages))
            .await
            .unwrap()
            .text(),
        "done"
    );
    let calls = server.received_requests().await.unwrap();
    let replay: Value = serde_json::from_slice(&calls[1].body).unwrap();
    assert_eq!(
        replay["messages"][1]["tool_calls"][0]["extra_content"],
        extra
    );
    assert!(
        replay["messages"][1]["tool_calls"][1]
            .get("extra_content")
            .is_none()
    );
    assert_eq!(
        replay["messages"][1]["tool_calls"][0]["function"]["arguments"],
        "{}"
    );
    assert_eq!(replay["messages"][2]["role"], "tool");
}

#[test]
fn old_generated_calls_still_deserialize_without_metadata() {
    let old = json!({"type":"tool-call","tool_call_id":"old","tool_name":"lookup","input":{},"raw_input":"{}"});
    let call: GeneratedPart = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(
        serde_json::to_value(call).unwrap(),
        json!({"type":"tool-call","tool_call_id":"old","tool_name":"lookup","input":{},"raw_input":"{}","provider_executed":false})
    );
}
