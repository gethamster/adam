//! AI #23291 through native tool execution, follow-up requests and recovered history.
use adam_definitions::context::CancelToken;
use adam_harness::model_call::{
    ModelCallSettings, ModelTool, ModelToolSet, NormalizedToolOutcome, run_model_step,
};
use adam_model::providers::OpenAiResponsesModel;
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn definition() -> Value {
    json!({"type":"function","name":"list_issues","parameters":{"type":"object","properties":{"team":{"type":"string"}},"required":["team"],"additionalProperties":false},"strict":true})
}

async fn fixture() -> (String, tokio::task::JoinHandle<Vec<Value>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut requests = vec![];
        for call in 0..5 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut received = vec![];
            let header_end = loop {
                let mut buffer = [0; 2048];
                let count = socket.read(&mut buffer).await.unwrap();
                assert!(count > 0);
                received.extend_from_slice(&buffer[..count]);
                if let Some(index) = received.windows(4).position(|w| w == b"\r\n\r\n") {
                    break index + 4;
                }
            };
            let headers = String::from_utf8_lossy(&received[..header_end]);
            assert!(headers.starts_with("POST /responses "));
            let length = headers
                .lines()
                .find_map(|line| {
                    line.split_once(':')
                        .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                        .map(|(_, value)| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            while received.len() < header_end + length {
                let mut buffer = [0; 2048];
                let count = socket.read(&mut buffer).await.unwrap();
                assert!(count > 0);
                received.extend_from_slice(&buffer[..count]);
            }
            requests
                .push(serde_json::from_slice(&received[header_end..header_end + length]).unwrap());
            let item = json!({"type":"function_call","id":format!("fc_{call}"),"call_id":format!("call_{call}"),"name":"list_issues","arguments":json!({"team":if call==4 {json!(123)}else{json!("SDK")}}).to_string(),"status":"completed"});
            let mut chunks = vec![];
            if call % 2 == 0 {
                let mut added = item.clone();
                added["arguments"] = json!("");
                chunks.push(
                    json!({"type":"response.output_item.added","output_index":0,"item":added}),
                );
                chunks
                    .push(json!({"type":"response.output_item.done","output_index":0,"item":item}));
            }
            chunks.push(json!({"type":"response.completed","response":{"id":format!("resp_{call}"),"model":"gpt-5.4","status":"completed","usage":{"input_tokens":10,"output_tokens":5}}}));
            let body = chunks
                .iter()
                .map(|chunk| format!("data: {chunk}\n\n"))
                .collect::<String>();
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
        requests
    });
    (format!("http://{address}"), task)
}

#[tokio::test]
async fn history_loaded_tools_execute_after_followup_and_restore_but_invalid_input_does_not() {
    for store in [false, true] {
        let (base, server) = fixture().await;
        let effects = Arc::new(AtomicUsize::new(0));
        let mut tool = ModelTool::client_side(
            "list_issues",
            None,
            definition()["parameters"].as_object().unwrap().clone(),
        );
        *tool.spec.provider_options_mut() =
            serde_json::from_value(json!({"openai":{"omitFromRequestTools":true}})).unwrap();
        let counter = effects.clone();
        tool.execute = Some(Arc::new(move |input, _| {
            let counter = counter.clone();
            Box::pin(async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(NormalizedToolOutcome::Value(
                    json!({"team":input["team"],"issues":["SDK-1"]}),
                ))
            })
        }));
        let mut tools = ModelToolSet::new();
        tools.insert(
            "search".into(),
            ModelTool::client_side(
                "search",
                None,
                json!({"type":"object"}).as_object().unwrap().clone(),
            ),
        );
        tools.insert("list_issues".into(), tool);
        let settings = ModelCallSettings {
            model: Arc::new(OpenAiResponsesModel::new("gpt-5.4", "fixture").with_base_url(base)),
            instructions: vec![],
            tools,
            headers: Default::default(),
            reasoning: None,
            provider_options: serde_json::from_value(json!({"openai":{"store":store}})).unwrap(),
            max_output_tokens: Some(128),
            abort: CancelToken::new(),
            approvals_enabled: false,
        };
        let mut history: Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"user","content":"Find Linear and list issues for SDK."},
            {"role":"assistant","content":[{"type":"tool-call","toolName":"search","toolCallId":"search-call","input":{}}]},
            {"role":"tool","content":[{"type":"tool-result","toolName":"search","toolCallId":"search-call","output":{"type":"json","value":[{"connection":"linear","tool":"list_issues"}]},"providerOptions":{"openai":{"additionalTools":[definition()]}}}]}
        ])).unwrap();
        // Native model-step continuation retains the complete executable registry.
        for invocation in 0..2 {
            for step in 0..2 {
                let (stream, outcome) =
                    run_model_step(settings.clone(), history.clone()).into_parts();
                let _parts: Vec<_> = stream.collect().await;
                let result = outcome.wait().await.unwrap();
                if step == 0 {
                    assert_eq!(result.tool_results.len(), 1);
                } else {
                    assert!(result.tool_calls.is_empty());
                }
                history.extend(result.response_messages);
            }
            assert_eq!(effects.load(Ordering::SeqCst), invocation + 1);
            history = serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap();
            history.push(ModelMessage::user_text("List issues again."));
        }
        let (stream, outcome) = run_model_step(settings, history).into_parts();
        let _parts: Vec<_> = stream.collect().await;
        let invalid = outcome.wait().await.unwrap();
        assert_eq!(invalid.tool_calls.len(), 1);
        assert!(invalid.tool_calls[0].invalid.is_some());
        assert_eq!(effects.load(Ordering::SeqCst), 2);
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 5);
        let prefix = &requests[0]["input"].as_array().unwrap()[..4];
        for request in &requests {
            assert_eq!(&request["input"].as_array().unwrap()[..4], prefix);
            assert_eq!(
                request["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|item| item["type"] == "additional_tools")
                    .count(),
                1
            );
            assert_eq!(
                request["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|tool| tool["name"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                vec!["search"]
            );
        }
        assert_eq!(
            requests[1]["input"].as_array().unwrap().last().unwrap()["type"],
            "function_call_output"
        );
        assert_eq!(
            requests[3]["input"].as_array().unwrap().last().unwrap()["call_id"],
            "call_2"
        );
        let mut expected = requests[1]["input"].as_array().unwrap().clone();
        expected.push(
            json!({"role":"user","content":[{"type":"input_text","text":"List issues again."}]}),
        );
        assert_eq!(requests[2]["input"], json!(expected));
    }
}
