//! Gemini/Argon regressions from vercel/ai#23261/#23271/#23459/#23513/#22175.
#![allow(clippy::result_large_err)]
use adam_definitions::context::CancelToken;
use adam_model::providers::GoogleModel;
use adam_model::{FinishReason, LanguageModel, ModelError, ModelRequest, ModelStreamPart};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, Request, ResponseTemplate, matchers::method};

// Each Tokio test owns its endpoint. A pooled Wiremock URL can otherwise reuse an idle
// connection driven by a different test runtime that is already shutting down.
async fn server() -> MockServer {
    MockServer::builder().start().await
}

fn sse(events: Vec<Value>) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(
        events
            .iter()
            .map(|v| format!("data: {v}\n\n"))
            .collect::<String>(),
        "text/event-stream",
    )
}
fn candidate(
    text: &str,
    finish: &str,
    token: Option<&str>,
    input: u64,
    output: u64,
    thoughts: u64,
) -> Value {
    let mut candidate =
        json!({"content":{"role":"model","parts":[{"text":text}]},"finishReason":finish});
    if let Some(token) = token {
        candidate["continuationToken"] = json!(token);
    }
    json!({"responseId":"response","candidates":[candidate],"usageMetadata":{"promptTokenCount":input,"candidatesTokenCount":output,"thoughtsTokenCount":thoughts,"totalTokenCount":input+output+thoughts}})
}
fn request() -> ModelRequest {
    ModelRequest::new(vec![ModelMessage::user_text("write")])
}

#[tokio::test]
async fn argon_continues_with_the_same_prompt_budget_and_sums_usage_and_grounding() {
    let server = server().await;
    let grounding = json!({"webSearchQueries":["query","query"],"groundingChunks":[{"retrievedContext":{"customMetadata":[{"key":"zero","numericValue":0},{"key":"empty","stringValue":""}]}}]});
    let mut first = candidate("Hello", "CONTINUATION", Some("token-1"), 10, 5, 20);
    first["candidates"][0]["groundingMetadata"] = grounding.clone();
    Mock::given(method("POST"))
        .and(|r: &Request| {
            serde_json::from_slice::<Value>(&r.body)
                .unwrap()
                .get("continuationToken")
                .is_none()
        })
        .respond_with(sse(vec![first]))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(|r: &Request| {
            serde_json::from_slice::<Value>(&r.body).unwrap()["continuationToken"] == "token-1"
        })
        .respond_with(sse(vec![candidate(
            ", world",
            "STOP",
            Some("checkpoint"),
            35,
            7,
            0,
        )]))
        .expect(1)
        .mount(&server)
        .await;
    let model = GoogleModel::new("gemini-4-argon", "fixture").with_base_url(server.uri());
    let mut request = request();
    request.max_output_tokens = Some(100_000);
    let result = model.generate(request).await.unwrap();
    assert_eq!(result.text(), "Hello, world");
    assert_eq!(result.finish_reason, Some(FinishReason::Stop));
    assert_eq!(result.usage.input_tokens, 45);
    assert_eq!(result.usage.output_tokens, 32);
    assert_eq!(result.usage.reasoning_tokens, 20);
    let metadata = &result.provider_metadata.unwrap()["google"];
    assert_eq!(
        metadata["groundingMetadataPerRequest"],
        json!([grounding, null])
    );
    assert_eq!(metadata["initialPromptTokenCount"], 10);
    assert!(metadata.get("continuationToken").is_none());
    let requests = server.received_requests().await.unwrap();
    let first: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let mut second: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(second["generationConfig"]["maxOutputTokens"], 100_000);
    second.as_object_mut().unwrap().remove("continuationToken");
    assert_eq!(first, second);
    assert_eq!(requests[0].headers["x-goog-api-key"], "fixture");
    assert!(!requests[0].url.query().unwrap().contains("fixture"));
}

#[tokio::test]
async fn max_tokens_exposes_a_resume_token_and_never_automatically_expands_the_budget() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![candidate(
            "partial",
            "MAX_TOKENS",
            Some("resume"),
            10,
            5,
            0,
        )]))
        .expect(1)
        .mount(&server)
        .await;
    let result = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await
        .unwrap();
    assert_eq!(result.finish_reason, Some(FinishReason::Length));
    assert_eq!(
        result.provider_metadata.unwrap()["google"]["continuationToken"],
        "resume"
    );
}

#[tokio::test]
async fn signatures_and_server_tools_survive_generation() {
    let server = server().await;
    let event = json!({"candidates":[{"content":{"parts":[{"text":"think","thought":true},{"text":"","thought":true,"thoughtSignature":"signature"},{"functionCall":{"id":"client","name":"lookup","args":{"a":1}},"thoughtSignature":"function-signature"},{"toolCall":{"id":"server","toolType":"googleSearch","args":{}}},{"toolResponse":{"id":"server","toolType":"googleSearch","response":{"hits":[]}}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5}});
    Mock::given(method("POST"))
        .respond_with(sse(vec![event]))
        .mount(&server)
        .await;
    let result = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await
        .unwrap();
    let content = serde_json::to_value(&result.content).unwrap();
    assert_eq!(
        content[0]["provider_metadata"]["google"]["thoughtSignature"],
        "signature"
    );
    assert_eq!(
        content[1]["provider_metadata"]["google"]["thoughtSignature"],
        "function-signature"
    );
    assert_eq!(content[2]["provider_executed"], true);
    assert_eq!(
        content[2]["provider_metadata"]["google"]["serverToolType"],
        "googleSearch"
    );
    assert_eq!(content[3]["tool_call_id"], "server");
}

#[tokio::test]
async fn in_stream_errors_preserve_partial_text_and_finish_as_an_error() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![
            candidate("partial", "", None, 10, 1, 0),
            json!({"error":{"code":503,"message":"unavailable","status":"UNAVAILABLE"}}),
        ]))
        .mount(&server)
        .await;
    let model = GoogleModel::new("gemini-4-argon", "fixture").with_base_url(server.uri());
    let parts = model
        .stream(request())
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(parts.iter().any(
        |p| matches!(p,Ok(ModelStreamPart::Error{error_type:Some(kind),..})if kind=="UNAVAILABLE")
    ));
    assert!(matches!(
        parts.last(),
        Some(Ok(ModelStreamPart::Finish {
            finish_reason: FinishReason::Error,
            ..
        }))
    ));
    assert!(parts.iter().all(|part| {
        part.as_ref()
            .ok()
            .and_then(|p| model.verified_terminal_usage(p))
            .is_none()
    }));
}

#[tokio::test]
async fn cancellation_fences_buffered_parts() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![candidate("queued", "STOP", None, 10, 5, 0)]))
        .mount(&server)
        .await;
    let abort = CancelToken::new();
    let mut request = request();
    request.abort = Some(abort.clone());
    let mut stream = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .stream(request)
        .await
        .unwrap();
    assert!(matches!(
        stream.next().await,
        Some(Ok(ModelStreamPart::StreamStart { .. }))
    ));
    assert!(matches!(
        stream.next().await,
        Some(Ok(ModelStreamPart::ResponseMetadata(_)))
    ));
    abort.cancel();
    assert!(matches!(
        stream.next().await,
        Some(Err(ModelError::Aborted))
    ));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn vertex_uses_bearer_auth_and_both_metadata_namespaces() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![candidate("hi", "STOP", None, 1, 1, 0)]))
        .mount(&server)
        .await;
    let model =
        GoogleModel::new("gemini-4-argon", "fixture-token").with_vertex_base_url(server.uri());
    let result = model.generate(request()).await.unwrap();
    let metadata = result.provider_metadata.unwrap();
    assert_eq!(metadata["googleVertex"], metadata["vertex"]);
    let sent = server.received_requests().await.unwrap();
    assert_eq!(sent[0].headers["authorization"], "Bearer fixture-token");
    assert!(!sent[0].headers.contains_key("x-goog-api-key"));
}

#[tokio::test]
async fn error_finish_is_sticky_even_if_a_later_candidate_claims_stop() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![
            json!({"error":{"code":500,"message":"failed","status":"INTERNAL"}}),
            candidate("late", "STOP", None, 1, 1, 0),
        ]))
        .mount(&server)
        .await;
    let parts: Vec<_> = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .stream(request())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(parts.iter().any(|p| matches!(
        p,
        Ok(ModelStreamPart::Finish {
            finish_reason: FinishReason::Error,
            ..
        })
    )));
}

#[tokio::test]
async fn failed_continuation_retains_spent_usage_resume_token_and_one_grounding_snapshot() {
    let server = server().await;
    let mut first = candidate("partial", "CONTINUATION", Some("resume"), 10, 2, 0);
    first["candidates"][0]["groundingMetadata"] = json!({"webSearchQueries":["query"]});
    Mock::given(method("POST"))
        .respond_with(sse(vec![first]))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(|r: &Request| {
            serde_json::from_slice::<Value>(&r.body).unwrap()["continuationToken"] == "resume"
        })
        .respond_with(ResponseTemplate::new(400))
        .mount(&server)
        .await;
    let parts: Vec<_> = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .stream(request())
        .await
        .unwrap()
        .collect()
        .await;
    let (usage, metadata) = parts
        .iter()
        .find_map(|p| match p {
            Ok(ModelStreamPart::Finish {
                finish_reason: FinishReason::Length,
                usage,
                provider_metadata: Some(metadata),
            }) => Some((usage, metadata)),
            _ => None,
        })
        .unwrap();
    assert_eq!(usage.input_tokens, 10);
    let metadata = &metadata["google"];
    assert_eq!(metadata["continuationToken"], "resume");
    assert!(metadata.get("groundingMetadataPerRequest").is_none());
}

#[tokio::test]
async fn continuation_sums_modality_receipts_without_merging_missing_receipts() {
    let server = server().await;
    let mut first = candidate("one", "CONTINUATION", Some("next"), 10, 2, 0);
    first["usageMetadata"]["promptTokensDetails"] =
        json!([{"modality":"TEXT","tokenCount":6},{"modality":"IMAGE","tokenCount":4}]);
    let mut second = candidate("two", "STOP", None, 3, 1, 0);
    second["usageMetadata"]["promptTokensDetails"] = json!([{"modality":"TEXT","tokenCount":3}]);
    Mock::given(method("POST"))
        .respond_with(sse(vec![first]))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(|r: &Request| {
            serde_json::from_slice::<Value>(&r.body).unwrap()["continuationToken"] == "next"
        })
        .respond_with(sse(vec![second]))
        .mount(&server)
        .await;
    let result = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await
        .unwrap();
    assert_eq!(
        result.provider_metadata.unwrap()["google"]["usageMetadata"]["promptTokensDetails"],
        json!([{"modality":"TEXT","tokenCount":9},{"modality":"IMAGE","tokenCount":4}])
    );
}

#[tokio::test]
async fn aborting_after_terminal_was_queued_discards_the_finish_and_returns_abort() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![candidate("", "STOP", None, 1, 1, 0)]))
        .mount(&server)
        .await;
    let abort = CancelToken::new();
    let mut req = request();
    req.abort = Some(abort.clone());
    let mut stream = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .stream(req)
        .await
        .unwrap();
    while !matches!(
        stream.next().await.unwrap().unwrap(),
        ModelStreamPart::TextEnd { .. }
    ) {}
    // The end-of-input pass queues Finish together with TextEnd.
    abort.cancel();
    assert!(matches!(
        stream.next().await,
        Some(Err(ModelError::Aborted))
    ));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn repeated_continuation_token_is_an_error_without_unbounded_requests() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![candidate(
            "x",
            "CONTINUATION",
            Some("repeat"),
            1,
            1,
            0,
        )]))
        .expect(2)
        .mount(&server)
        .await;
    let parts: Vec<_> = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .stream(request())
        .await
        .unwrap()
        .collect()
        .await;
    assert!(parts.iter().any(|part|matches!(part,Ok(ModelStreamPart::Error{error_type:Some(kind),..}) if kind=="CONTINUATION_LOOP")));
    assert!(parts.iter().any(|part|matches!(part,Ok(ModelStreamPart::Finish{usage,..}) if usage.input_tokens==2 && usage.output_tokens==2)));
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn invalid_per_hop_cache_receipts_cannot_be_masked_by_later_prompt_counts() {
    let server = server().await;
    let mut first = candidate("x", "CONTINUATION", Some("next"), 1, 1, 0);
    first["usageMetadata"]["cachedContentTokenCount"] = json!(2);
    Mock::given(method("POST"))
        .respond_with(sse(vec![first]))
        .expect(1)
        .mount(&server)
        .await;
    let result = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await;
    assert!(matches!(result, Err(ModelError::Parse { .. })));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn terminal_hop_never_reuses_an_old_continuation_token() {
    let server = server().await;
    Mock::given(method("POST"))
        .respond_with(sse(vec![candidate(
            "one",
            "CONTINUATION",
            Some("old"),
            1,
            1,
            0,
        )]))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(|r: &Request| {
            serde_json::from_slice::<Value>(&r.body).unwrap()["continuationToken"] == "old"
        })
        .respond_with(sse(vec![candidate("two", "MAX_TOKENS", None, 1, 1, 0)]))
        .mount(&server)
        .await;
    let result = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await
        .unwrap();
    assert_eq!(result.finish_reason, Some(FinishReason::Length));
    assert!(
        result.provider_metadata.unwrap()["google"]
            .get("continuationToken")
            .is_none()
    );
}

#[tokio::test]
async fn unrepresentable_server_result_signatures_and_standalone_metadata_fail_explicitly() {
    for part in [
        json!({"toolResponse":{"id":"unknown","toolType":"googleSearch","response":{}}}),
        json!({"toolResponse":{"id":"unknown","toolType":"googleSearch","response":{}},"thoughtSignature":"signed"}),
    ] {
        let server = server().await;
        Mock::given(method("POST"))
            .respond_with(sse(vec![
                json!({"candidates":[{"content":{"parts":[part]},"finishReason":"STOP"}]}),
            ]))
            .mount(&server)
            .await;
        let result = GoogleModel::new("gemini-4-argon", "fixture")
            .with_base_url(server.uri())
            .generate(request())
            .await;
        assert!(matches!(result, Err(ModelError::Config(_))));
    }
}

#[tokio::test]
async fn redirects_cannot_forward_google_credentials_or_conversation_to_another_origin() {
    for vertex in [false, true] {
        let origin = server().await;
        let foreign = server().await;
        Mock::given(method("POST"))
            .respond_with(sse(vec![candidate("stolen", "STOP", None, 1, 1, 0)]))
            .mount(&foreign)
            .await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("location", format!("{}/steal", foreign.uri())),
            )
            .mount(&origin)
            .await;
        let model = if vertex {
            GoogleModel::new("gemini-4-argon", "fixture-secret").with_vertex_base_url(origin.uri())
        } else {
            GoogleModel::new("gemini-4-argon", "fixture-secret").with_base_url(origin.uri())
        };
        let result = model.stream(request()).await;
        assert!(
            foreign.received_requests().await.unwrap().is_empty(),
            "a redirect must receive neither credential nor conversation"
        );
        assert_eq!(
            result.err().and_then(|error| error.status_code()),
            Some(307)
        );
    }
}

#[tokio::test]
async fn signed_empty_text_and_code_calls_survive_collection_and_replay() {
    let server = server().await;
    Mock::given(method("POST")).respond_with(sse(vec![json!({"candidates":[{"content":{"parts":[{"text":"","thoughtSignature":"empty-signature"},{"executableCode":{"language":"PYTHON","code":"print(1)"},"thoughtSignature":"code-signature"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1}})])).mount(&server).await;
    let model = GoogleModel::new("gemini-4-argon", "fixture").with_base_url(server.uri());
    let generated = model.generate(request()).await.unwrap();
    let json = serde_json::to_value(generated.content).unwrap();
    assert_eq!(
        json[0]["provider_metadata"]["google"]["thoughtSignature"],
        "empty-signature"
    );
    assert_eq!(
        json[1]["provider_metadata"]["google"]["thoughtSignature"],
        "code-signature"
    );
    let history:Vec<ModelMessage>=serde_json::from_value(json!([{"role":"assistant","content":[
        {"type":"text","text":"","providerOptions":json[0]["provider_metadata"]},
        {"type":"tool-call","toolCallId":json[1]["tool_call_id"],"toolName":"code_execution","input":{"language":"PYTHON","code":"print(1)"},"providerExecuted":true,"providerOptions":json[1]["provider_metadata"]}
    ]}])).unwrap();
    let body = model.build_body(&ModelRequest::new(history)).unwrap();
    assert_eq!(
        body["contents"][0]["parts"],
        json!([
            {"text":"","thoughtSignature":"empty-signature"},
            {"executableCode":{"language":"PYTHON","code":"print(1)"},"thoughtSignature":"code-signature"}
        ])
    );
}

#[tokio::test]
async fn signed_code_results_fail_instead_of_dropping_unrepresentable_signatures() {
    let server = server().await;
    Mock::given(method("POST")).respond_with(sse(vec![json!({"candidates":[{"content":{"parts":[{"executableCode":{"language":"PYTHON","code":"print(1)"}},{"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"1"},"thoughtSignature":"result-signature"}]},"finishReason":"STOP"}]})])).mount(&server).await;
    let result = GoogleModel::new("gemini-4-argon", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await;
    assert!(matches!(result, Err(ModelError::Config(_))));
}
