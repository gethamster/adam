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
    fixture_calls(
        (0..5)
            .map(|call| {
                (call % 2 == 0).then(|| {
                    (
                        "list_issues",
                        json!({"team":if call==4{json!(123)}else{json!("SDK")}}),
                    )
                })
            })
            .collect(),
    )
    .await
}

async fn fixture_calls(
    calls: Vec<Option<(&'static str, Value)>>,
) -> (String, tokio::task::JoinHandle<Vec<Value>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut requests = vec![];
        for (call, next) in calls.into_iter().enumerate() {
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
            let mut chunks = vec![];
            if let Some((name, input)) = next {
                let item = json!({"type":"function_call","id":format!("fc_{call}"),"call_id":format!("call_{call}"),"name":name,"arguments":input.to_string(),"status":"completed"});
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
            usage_observation: None,
            approval_resume_tools: Default::default(),
            approval_resume_contexts: Default::default(),
            inline_completion_journal: adam_harness::inline_completion::current_journal(),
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

// The pinned example's prepareStep returns new messages annotated from actual
// connection-search results. It does not remove tools from the executable set.
fn prepare_discovered_history(messages: &[ModelMessage]) -> Vec<ModelMessage> {
    let mut projected = serde_json::to_value(messages).unwrap();
    for message in projected.as_array_mut().unwrap() {
        if message["role"] != "tool" {
            continue;
        }
        for part in message["content"].as_array_mut().unwrap() {
            if part["type"] != "tool-result"
                || part["toolName"] != "connection_search"
                || part["output"]["type"] != "json"
            {
                continue;
            }
            let descriptor = &part["output"]["value"];
            assert_eq!(descriptor["connected"], true);
            let mut discovered = definition();
            discovered["name"] = descriptor["tool"].clone();
            part["providerOptions"] = json!({"openai":{"additionalTools":[discovered]}});
        }
    }
    serde_json::from_value(projected).unwrap()
}

#[tokio::test]
async fn actual_search_execution_prepares_two_definition_positions_and_restores_without_research() {
    for store in [false, true] {
        let calls = vec![
            Some(("connection_search", json!({}))),
            Some(("list_issues", json!({"team":"SDK"}))),
            None,
            Some(("list_issues", json!({"team":"SDK"}))),
            None,
            Some(("connection_search", json!({}))),
            Some(("get_issue", json!({"team":"SDK"}))),
            None,
        ];
        let (base, server) = fixture_calls(calls).await;
        let searches = Arc::new(AtomicUsize::new(0));
        let lists = Arc::new(AtomicUsize::new(0));
        let gets = Arc::new(AtomicUsize::new(0));
        let mut tools = ModelToolSet::new();
        let mut search = ModelTool::client_side(
            "connection_search",
            None,
            json!({"type":"object","additionalProperties":false})
                .as_object()
                .unwrap()
                .clone(),
        );
        let counter = searches.clone();
        search.execute = Some(Arc::new(move |_, _| {
            let counter = counter.clone();
            Box::pin(async move {
                let invocation = counter.fetch_add(1, Ordering::SeqCst);
                Ok(NormalizedToolOutcome::Value(
                    json!({"tool":if invocation==0{"list_issues"}else{"get_issue"},"connected":true}),
                ))
            })
        }));
        tools.insert("connection_search".into(), search);
        for (name, effects) in [("list_issues", lists.clone()), ("get_issue", gets.clone())] {
            let mut tool = ModelTool::client_side(
                name,
                None,
                definition()["parameters"].as_object().unwrap().clone(),
            );
            *tool.spec.provider_options_mut() = serde_json::from_value(
                json!({"openai":{"omitFromRequestTools":true,"outputSchema":{"type":"object"}}}),
            )
            .unwrap();
            tool.execute = Some(Arc::new(move |input, _| {
                let effects = effects.clone();
                Box::pin(async move {
                    effects.fetch_add(1, Ordering::SeqCst);
                    Ok(NormalizedToolOutcome::Value(
                        json!({"team":input["team"],"issue":"SDK-1"}),
                    ))
                })
            }));
            tools.insert(name.into(), tool);
        }
        let settings = ModelCallSettings {
            usage_observation: None,
            approval_resume_tools: Default::default(),
            approval_resume_contexts: Default::default(),
            inline_completion_journal: adam_harness::inline_completion::current_journal(),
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
        let mut history = vec![ModelMessage::user_text(
            "Find the connection and list SDK issues.",
        )];
        for step in 0..8 {
            let before = serde_json::to_value(&history).unwrap();
            let prepared = prepare_discovered_history(&history);
            assert_eq!(serde_json::to_value(&history).unwrap(), before);
            assert_eq!(prepare_discovered_history(&prepared), prepared);
            let (stream, outcome) = run_model_step(settings.clone(), prepared).into_parts();
            let _parts: Vec<_> = stream.collect().await;
            let result = outcome.wait().await.unwrap();
            assert_eq!(
                result.tool_results.len(),
                usize::from(![2, 4, 7].contains(&step))
            );
            history.extend(result.response_messages);
            if step == 2 {
                assert_eq!(searches.load(Ordering::SeqCst), 1);
                assert_eq!(lists.load(Ordering::SeqCst), 1);
                history = serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap();
                history.push(ModelMessage::user_text(
                    "Use the discovered connection again.",
                ));
            }
            if step == 4 {
                assert_eq!(searches.load(Ordering::SeqCst), 1);
                assert_eq!(lists.load(Ordering::SeqCst), 2);
                history = serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap();
                history.push(ModelMessage::user_text("Find a second issue operation."));
            }
        }
        assert_eq!(searches.load(Ordering::SeqCst), 2);
        assert_eq!(lists.load(Ordering::SeqCst), 2);
        assert_eq!(gets.load(Ordering::SeqCst), 1);
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 8);
        for (index, body) in requests.iter().enumerate() {
            assert_eq!(
                body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|t| t["name"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                vec!["connection_search"]
            );
            let input = body["input"].as_array().unwrap();
            let positions: Vec<_> = input
                .iter()
                .enumerate()
                .filter(|(_, item)| item["type"] == "additional_tools")
                .collect();
            assert_eq!(
                positions.len(),
                if index == 0 {
                    0
                } else if index < 6 {
                    1
                } else {
                    2
                }
            );
            if index > 0 {
                assert_eq!(positions[0].1["tools"][0]["name"], "list_issues");
                assert_eq!(input[positions[0].0 - 1]["type"], "function_call_output");
                assert_eq!(input[positions[0].0 - 1]["call_id"], "call_0");
            }
            if index >= 6 {
                assert_eq!(positions[1].1["tools"][0]["name"], "get_issue");
                assert_eq!(input[positions[1].0 - 1]["call_id"], "call_5");
                assert!(positions[1].0 > positions[0].0);
            }
            if index > 1 {
                let prefix = requests[1]["input"].as_array().unwrap();
                assert_eq!(&input[..prefix.len()], prefix);
            }
        }
        let second = requests[6]["input"].as_array().unwrap();
        assert_eq!(
            &requests[7]["input"].as_array().unwrap()[..second.len()],
            second
        );
    }
}
