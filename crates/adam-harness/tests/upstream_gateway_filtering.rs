//! Earlier Gateway has examples: real native tool execution and serialized-history recovery.
#![allow(clippy::result_large_err)]
use adam_definitions::context::CancelToken;
use adam_harness::model_call::{
    HarnessStreamPart, ModelCallSettings, ModelTool, ModelToolSet, NormalizedToolOutcome,
    run_model_step,
};
use adam_model::providers::GatewayModel;
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn serve() -> (String, tokio::task::JoinHandle<Vec<Value>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut requests = vec![];
        for step in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = vec![];
            let header_end = loop {
                let mut buffer = [0; 2048];
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buffer[..n]);
                if let Some(i) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    break i + 4;
                }
            };
            let headers = String::from_utf8_lossy(&bytes[..header_end]);
            assert!(headers.starts_with("POST /chat/completions "));
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("authorization: bearer fixture")
            );
            assert!(!headers.contains("ai-language-model-id"));
            let len = headers
                .lines()
                .find_map(|line| {
                    line.split_once(':')
                        .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                        .map(|(_, v)| v.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            while bytes.len() < header_end + len {
                let mut buffer = [0; 2048];
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buffer[..n]);
            }
            let request: Value =
                serde_json::from_slice(&bytes[header_end..header_end + len]).unwrap();
            let eligible_wire = request["providerOptions"]["gateway"]["has"] == json!(["tool-use"]);
            requests.push(request);
            // This fixture checks the documented envelope; it does not simulate live eligibility.
            if !eligible_wire {
                let body=json!({"error":{"type":"invalid_request_error","message":"Missing required nested has constraint"}}).to_string();
                socket.write_all(format!("HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
                break;
            }
            let delta = if step == 0 {
                json!({"tool_calls":[{"index":0,"id":"weather-call","type":"function","function":{"name":"weather","arguments":"{\"location\":\"San Francisco\"}"},"extra_content":{"opaque":{"signature":"weather-signature"}}}]})
            } else {
                json!({"content":"San Francisco is 18 degrees and sunny."})
            };
            let body = format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"delta":delta,"finish_reason":if step==0 {"tool_calls"} else {"stop"}}]}),
                json!({"choices":[],"usage":{"prompt_tokens":4,"completion_tokens":2}})
            );
            socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
        requests
    });
    (format!("http://{addr}"), server)
}
async fn journey(byok: bool) {
    let (base, server) = serve().await;
    let effects = Arc::new(AtomicUsize::new(0));
    let model = Arc::new(
        GatewayModel::new("anthropic/claude-sonnet-4.6", "fixture", base).with_vercel_options(),
    );
    let mut weather=ModelTool::client_side("weather",None,json!({"type":"object","properties":{"location":{"type":"string"}},"required":["location"],"additionalProperties":false}).as_object().unwrap().clone());
    let executions = effects.clone();
    weather.execute = Some(Arc::new(move |input, _| {
        let executions = executions.clone();
        Box::pin(async move {
            assert_eq!(input["location"], "San Francisco");
            executions.fetch_add(1, Ordering::SeqCst);
            Ok(NormalizedToolOutcome::Value(
                json!({"location":input["location"],"temperature":18,"forecast":"sunny"}),
            ))
        })
    }));
    let mut tools = ModelToolSet::new();
    tools.insert("weather".into(), weather);
    let mut options = json!({"gateway":{"has":["tool-use"]}});
    if byok {
        options["gateway"]["byok"] = json!({"anthropic":[{"apiKey":"byok-fixture"}]});
    }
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
        provider_options: options.as_object().cloned(),
        max_output_tokens: Some(128),
        abort: CancelToken::new(),
        approvals_enabled: false,
    };
    let mut history = vec![ModelMessage::user_text(
        "What is the weather in San Francisco?",
    )];
    let (stream, outcome) = run_model_step(settings.clone(), history.clone()).into_parts();
    let first: Vec<_> = stream.collect().await;
    let result = outcome.wait().await.unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(result.tool_results.len(), 1);
    assert!(
        first
            .iter()
            .any(|p| matches!(p,HarnessStreamPart::ToolCall(call) if call.tool_name=="weather"))
    );
    history.extend(result.response_messages);
    let saved = serde_json::to_vec(&history).unwrap();
    let saved_text = String::from_utf8(saved.clone()).unwrap();
    assert!(!saved_text.contains("byok-fixture"));
    assert!(!saved_text.contains("apiKey"));
    let recovered: Vec<ModelMessage> = serde_json::from_slice(&saved).unwrap();
    let (stream, outcome) = run_model_step(settings, recovered).into_parts();
    let second: Vec<_> = stream.collect().await;
    let result = outcome.wait().await.unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(result.tool_calls.is_empty());
    assert!(result.tool_results.is_empty());
    assert_eq!(result.text, "San Francisco is 18 degrees and sunny.");
    assert!(!second.iter().any(|p| matches!(
        p,
        HarnessStreamPart::ToolCall(_) | HarnessStreamPart::ToolResult(_)
    )));
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 2);
    for req in &requests {
        assert_eq!(
            req["providerOptions"]["gateway"]["has"],
            json!(["tool-use"])
        );
        assert_eq!(
            req["providerOptions"]["gateway"].get("byok").is_some(),
            byok
        );
        assert!(req.get("has").is_none());
        assert!(req.get("byok").is_none());
    }
    assert_eq!(
        requests[1]["messages"][1]["tool_calls"][0]["extra_content"]["opaque"]["signature"],
        "weather-signature"
    );
    assert_eq!(requests[1]["messages"][2]["tool_call_id"], "weather-call");
    let result: Value =
        serde_json::from_str(requests[1]["messages"][2]["content"].as_str().unwrap()).unwrap();
    assert_eq!(
        result,
        json!({"location":"San Francisco","temperature":18,"forecast":"sunny"})
    );
}
#[tokio::test]
async fn system_credentials_keep_has_across_real_tool_execution_and_recovered_history() {
    journey(false).await;
}
#[tokio::test]
async fn byok_keeps_has_and_private_options_out_of_recovered_model_history() {
    journey(true).await;
}
