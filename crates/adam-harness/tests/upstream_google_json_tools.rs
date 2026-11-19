//! AI #21989: actual provider wire through public harness execution and recovered history.
#![allow(clippy::result_large_err)]
use adam_definitions::{BoxFuture, context::CancelToken};
use adam_harness::model_call::{
    HarnessStreamPart, ModelCallSettings, ModelTool, ModelToolSet, NormalizedToolOutcome,
    run_model_step,
};
use adam_model::providers::{GoogleModel, GroqModel};
use adam_model::{
    LanguageModel, ModelRequest, ModelResult, ModelStream, ResponseFormat, SharedModel, ToolChoice,
};
use adam_protocol::{AssistantContentPart, AssistantMessageContent, ModelMessage};
use futures::StreamExt;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
// The caller supplies array output schema and per-step choice through the public wrapper seam.
struct StructuredModel {
    model: SharedModel,
    calls: AtomicUsize,
}
impl LanguageModel for StructuredModel {
    fn provider(&self) -> &str {
        self.model.provider()
    }
    fn model_id(&self) -> &str {
        self.model.model_id()
    }
    fn verified_terminal_usage(
        &self,
        part: &adam_model::ModelStreamPart,
    ) -> Option<adam_model::ModelUsage> {
        self.model.verified_terminal_usage(part)
    }
    fn stream(&self, mut request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        request.response_format=Some(ResponseFormat::Json{schema:json!({"type":"array","items":{"type":"object","properties":{"date":{"type":"string"}},"required":["date"]}}).as_object().cloned(),name:None,description:None});
        request.tool_choice = Some(if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            ToolChoice::Tool {
                tool_name: "resolveDate".into(),
            }
        } else {
            ToolChoice::Auto
        });
        self.model.stream(request)
    }
}
async fn serve(google: bool) -> (String, tokio::task::JoinHandle<Vec<Value>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut requests = vec![];
        for step in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut received = vec![];
            let header_end = loop {
                let mut buffer = [0; 2048];
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                received.extend_from_slice(&buffer[..n]);
                if let Some(index) = received.windows(4).position(|w| w == b"\r\n\r\n") {
                    break index + 4;
                }
            };
            let headers = String::from_utf8_lossy(&received[..header_end]);
            if google {
                assert!(headers.starts_with(
                    "POST /models/gemini-2.5-flash-lite:streamGenerateContent?alt=sse "
                ));
                assert!(
                    headers
                        .to_ascii_lowercase()
                        .contains("x-goog-api-key: fixture")
                );
            } else {
                assert!(headers.starts_with("POST /chat/completions "));
                assert!(
                    headers.to_ascii_lowercase().contains(
                        "authorization: Bearer fixture"
                            .to_ascii_lowercase()
                            .as_str()
                    )
                );
            }
            let length = headers
                .lines()
                .find_map(|line| {
                    line.split_once(':')
                        .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                        .map(|(_, length)| length.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            while received.len() < header_end + length {
                let mut buffer = [0; 2048];
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                received.extend_from_slice(&buffer[..n]);
            }
            requests.push(
                serde_json::from_slice::<Value>(&received[header_end..header_end + length])
                    .unwrap(),
            );
            let name = if step == 0 { "resolveDate" } else { "json" };
            let id = if step == 0 { "application" } else { "response" };
            let signature = if step == 0 {
                "application-signature"
            } else {
                "response-signature"
            };
            let input = if step == 0 {
                json!({})
            } else {
                json!([{"date":"2031-06-17"}])
            };
            let body = if google {
                let mut parts = vec![];
                if step == 1 {
                    parts.push(json!({"text":"Explanation must disappear."}));
                }
                parts.push(json!({"functionCall":{"id":id,"name":name,"args":input},"thoughtSignature":signature}));
                format!(
                    "data: {}\n\n",
                    json!({"candidates":[{"content":{"role":"model","parts":parts},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":8}})
                )
            } else {
                format!(
                    "data: {}\n\ndata: [DONE]\n\n",
                    json!({"choices":[{"delta":{"content":"Explanation must disappear.","tool_calls":[{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":input.to_string()},"extra_content":{"opaque":{"signature":signature}}}]},"finish_reason":"tool_calls"}],"x_groq":{"usage":{"prompt_tokens":4,"completion_tokens":8}}})
                )
            };
            socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
        requests
    });
    (format!("http://{address}"), task)
}
async fn journey(google: bool) {
    let (base, server) = serve(google).await;
    let effects = Arc::new(AtomicUsize::new(0));
    let provider: SharedModel = if google {
        Arc::new(GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_base_url(base))
    } else {
        Arc::new(GroqModel::new("openai/gpt-oss-120b", "fixture").with_base_url(base))
    };
    let model = Arc::new(StructuredModel {
        model: provider,
        calls: AtomicUsize::new(0),
    });
    let mut tool = ModelTool::client_side(
        "resolveDate",
        None,
        json!({"type":"object","properties":{},"additionalProperties":false})
            .as_object()
            .unwrap()
            .clone(),
    );
    let executions = effects.clone();
    tool.execute = Some(Arc::new(move |_, _| {
        let executions = executions.clone();
        Box::pin(async move {
            executions.fetch_add(1, Ordering::SeqCst);
            Ok(NormalizedToolOutcome::Value(json!({"date":"2031-06-17"})))
        })
    }));
    let mut tools = ModelToolSet::new();
    tools.insert("resolveDate".into(), tool);
    let settings = ModelCallSettings {
        usage_observation: None,
        approval_resume_tools: Default::default(),
        approval_resume_contexts: Default::default(),
        inline_completion_journal: adam_harness::inline_completion::current_journal(),
        model,
        instructions: vec![],
        tools,
        headers: Default::default(),
        reasoning: None,
        provider_options: None,
        max_output_tokens: Some(128),
        abort: CancelToken::new(),
        approvals_enabled: false,
    };
    let mut history = vec![ModelMessage::user_text("Find the date.")];
    let (stream, outcome) = run_model_step(settings.clone(), history.clone()).into_parts();
    let first: Vec<_> = stream.collect().await;
    let result = outcome.wait().await.unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(result.tool_results.len(), 1);
    assert!(
        first
            .iter()
            .any(|p| matches!(p,HarnessStreamPart::ToolCall(call)if call.tool_name=="resolveDate"))
    );
    history.extend(result.response_messages);
    let saved = serde_json::to_vec(&history).unwrap();
    let recovered: Vec<ModelMessage> = serde_json::from_slice(&saved).unwrap();
    let (stream, outcome) = run_model_step(settings, recovered).into_parts();
    let second: Vec<_> = stream.collect().await;
    let result = outcome.wait().await.unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(result.tool_calls.is_empty());
    assert!(result.tool_results.is_empty());
    assert_eq!(result.text, "[{\"date\":\"2031-06-17\"}]");
    assert_eq!(result.finish_reason, adam_model::FinishReason::Stop);
    assert!(!second.iter().any(|p| matches!(
        p,
        HarnessStreamPart::ToolCall(_)
            | HarnessStreamPart::ToolInputStart { .. }
            | HarnessStreamPart::ToolResult(_)
    )));
    let ModelMessage::Assistant {
        content: AssistantMessageContent::Parts(parts),
        ..
    } = &result.response_messages[0]
    else {
        panic!("assistant response missing")
    };
    let metadata = parts
        .iter()
        .find_map(|p| {
            if let AssistantContentPart::Text {
                text,
                provider_options: Some(m),
            } = p
            {
                assert_eq!(text, "[{\"date\":\"2031-06-17\"}]");
                Some(m)
            } else {
                None
            }
        })
        .unwrap();
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 2);
    if google {
        assert_eq!(metadata["google"]["thoughtSignature"], "response-signature");
        assert_eq!(
            requests[0]["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"],
            json!(["resolveDate"])
        );
        assert_eq!(
            requests[1]["contents"][1]["parts"][0]["thoughtSignature"],
            "application-signature"
        );
        assert_eq!(
            requests[1]["contents"][2]["parts"][0]["functionResponse"]["response"],
            json!({"name":"resolveDate","content":{"date":"2031-06-17"}})
        );
    } else {
        assert_eq!(
            metadata["openaiChat"]["extraContent"]["opaque"]["signature"],
            "response-signature"
        );
        assert_eq!(
            requests[0]["tool_choice"],
            json!({"type":"function","function":{"name":"resolveDate"}})
        );
        assert_eq!(
            requests[1]["messages"][1]["tool_calls"][0]["extra_content"]["opaque"]["signature"],
            "application-signature"
        );
        assert_eq!(requests[1]["messages"][2]["tool_call_id"], "application");
        assert_eq!(
            serde_json::from_str::<Value>(requests[1]["messages"][2]["content"].as_str().unwrap())
                .unwrap(),
            json!({"date":"2031-06-17"})
        );
    }
}
#[tokio::test]
async fn actual_google_tool_effect_once_recovered_history_then_json_response() {
    journey(true).await;
}
#[tokio::test]
async fn actual_groq_tool_effect_once_recovered_history_then_json_response() {
    journey(false).await;
}
