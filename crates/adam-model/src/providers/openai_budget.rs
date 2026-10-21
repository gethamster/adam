//! Strict Responses budgets validate the final wire shape, never a character/token estimate.
use super::*;

pub(super) fn strict_body(
    model: &OpenAiResponsesModel,
    request: &ModelRequest,
    ceiling: u64,
) -> ModelResult<JsonObject> {
    if ceiling == 0 {
        return Err(ModelError::config("Output token ceiling must be positive"));
    }
    if !qualified_endpoint(&model.base_url) {
        return Err(ModelError::config(
            "Strict token budgets require the verified OpenAI endpoint",
        ));
    }
    let mut body = model.build_body(request)?;
    validate_text_body(&body)?;
    body.insert("max_output_tokens".into(), json!(ceiling));
    body.insert("store".into(), json!(false));
    body.insert("stream".into(), json!(true));
    Ok(body)
}

fn qualified_endpoint(base: &str) -> bool {
    if base == "https://api.openai.com/v1" {
        return true;
    }
    #[cfg(test)]
    if let Ok(url) = url::Url::parse(base) {
        return matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"));
    }
    false
}

fn validate_text_body(body: &JsonObject) -> ModelResult<()> {
    for key in body.keys() {
        if ![
            "model",
            "instructions",
            "input",
            "tools",
            "tool_choice",
            "reasoning",
            "include",
            "text",
            "temperature",
            "top_p",
            "parallel_tool_calls",
            "store",
            "stream",
            "max_output_tokens",
        ]
        .contains(&key.as_str())
        {
            return Err(ModelError::config(
                "Strict budgets reject external state and unqualified provider options",
            ));
        }
    }
    if body
        .get("tools")
        .and_then(JsonValue::as_array)
        .is_some_and(|tools| tools.iter().any(|tool| tool["type"] != "function"))
    {
        return Err(ModelError::config(
            "Strict budgets reject provider-executed tools",
        ));
    }
    let input = body
        .get("input")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| ModelError::config("Strict budgets require explicit input"))?;
    for item in input {
        match item.get("type").and_then(JsonValue::as_str) {
            Some("function_call") if item["arguments"].is_string() => {}
            Some("function_call_output") if item["output"].is_string() => {}
            Some("reasoning") => {}
            None | Some("message") => {
                if item["content"].is_string() {
                    continue;
                }
                let parts = item["content"]
                    .as_array()
                    .ok_or_else(|| ModelError::config("Strict budgets require text messages"))?;
                if parts.iter().any(|part| {
                    !["input_text", "output_text"].contains(&part["type"].as_str().unwrap_or(""))
                        || !part["text"].is_string()
                }) {
                    return Err(ModelError::config("Strict budgets reject multimodal input"));
                }
            }
            _ => {
                return Err(ModelError::config(
                    "Strict budgets reject opaque input references",
                ));
            }
        }
    }
    Ok(())
}

pub(super) async fn count(model: &OpenAiResponsesModel, request: ModelRequest) -> ModelResult<u64> {
    let mut body = strict_body(model, &request, 1)?;
    // Only Responses input-count parameters; retain every input-affecting field.
    for key in [
        "max_output_tokens",
        "stream",
        "store",
        "temperature",
        "top_p",
        "include",
    ] {
        body.remove(key);
    }
    let response = send_authenticated(
        PROVIDER,
        &model.auth,
        request.abort.as_ref(),
        |credential| {
            apply_bearer(
                http::credential_client()
                    .post(format!("{}/responses/input_tokens", model.base_url)),
                credential,
            )
            .json(&body)
        },
    )
    .await?;
    let mut response = response;
    let mut bytes = Vec::new();
    loop {
        let chunk = match request.abort.as_ref() {
            Some(abort) => tokio::select! {
                chunk = response.chunk() => chunk,
                _ = abort.cancelled() => return Err(ModelError::Aborted),
            },
            None => response.chunk().await,
        }
        .map_err(|_| ModelError::other("Input count response unavailable"))?;
        let Some(chunk) = chunk else {
            break;
        };
        if bytes.len().saturating_add(chunk.len()) > 16 * 1024 {
            return Err(ModelError::other("Input count response exceeds bound"));
        }
        bytes.extend_from_slice(&chunk);
    }
    let value: JsonValue = serde_json::from_slice(&bytes)
        .map_err(|_| ModelError::other("Invalid input count response"))?;
    value["input_tokens"]
        .as_u64()
        .ok_or_else(|| ModelError::other("Missing exact input token count"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_ceiling_overrides_options_and_denies_multimodal_or_external_state() {
        let model = OpenAiResponsesModel::new("test", "fixture");
        let mut request = ModelRequest::new(vec![ModelMessage::User {
            content: UserMessageContent::Text("hello".into()),
            provider_options: None,
            kind: None,
            metadata: None,
        }]);
        request.provider_options = Some(
            json!({"openai":{"max_output_tokens":99999}})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert_eq!(
            strict_body(&model, &request, 7).unwrap()["max_output_tokens"],
            7
        );
        request.provider_options=Some(json!({"openai":{"input":[{"role":"user","content":[{"type":"input_image","image_url":"https://invalid"}]}]}}).as_object().unwrap().clone());
        assert!(strict_body(&model, &request, 7).is_err());
        request.provider_options = Some(
            json!({"openai":{"previous_response_id":"external"}})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(strict_body(&model, &request, 7).is_err());
    }
    #[test]
    fn hosted_search_and_replayed_context_remain_outside_strict_budget_qualification() {
        let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("Search")]);
        request.tools = vec![ToolSpec::Provider {
            name: "search".into(),
            id: "openai.web_search".into(),
            args: JsonObject::new(),
            provider_options: None,
        }];
        assert!(strict_body(&model, &request, 7).is_err());
        request.tools.clear();
        request.messages=serde_json::from_value(json!([{"role":"assistant","content":[{"type":"tool-result","toolCallId":"ws","toolName":"web_search","output":{"type":"json","value":{"action":{"type":"search","query":"AI"}}}}]}])).unwrap();
        assert_eq!(
            model.build_body(&request).unwrap()["input"][0]["type"],
            "web_search_call"
        );
        assert!(strict_body(&model, &request, 7).is_err());
        request.provider_options = Some(
            json!({"openai":{"store":true}})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(strict_body(&model, &request, 7).is_err());
    }

    #[tokio::test]
    async fn exact_count_uses_provider_endpoint_without_generation() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses/input_tokens"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"input_tokens":327,"object":"response.input_tokens"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let model = OpenAiResponsesModel::new("test", "fixture").with_base_url(server.uri());
        assert_eq!(count(&model, ModelRequest::new(vec![])).await.unwrap(), 327);
    }
    #[tokio::test]
    async fn wire_ceiling_cannot_be_raised_by_provider_options() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{body_partial_json, method, path},
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .and(body_partial_json(json!({"max_output_tokens":7})))
            .respond_with(ResponseTemplate::new(200).set_body_string("data: [DONE]\n\n"))
            .expect(1)
            .mount(&server)
            .await;
        let model = OpenAiResponsesModel::new("test", "fixture").with_base_url(server.uri());
        let mut request = ModelRequest::new(vec![]);
        request.provider_options = Some(
            json!({"openai":{"max_output_tokens":99999}})
                .as_object()
                .unwrap()
                .clone(),
        );
        let _stream = model
            .stream_with_output_token_ceiling(request, 7)
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn codex_fails_closed_instead_of_stripping_strict_ceiling() {
        let model = crate::model_auth::chatgpt::CodexModel::new("test").unwrap();
        assert!(!model.supports_strict_token_budget());
        assert!(
            model
                .stream_with_output_token_ceiling(ModelRequest::default(), 10)
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn unknown_or_malformed_terminal_usage_never_becomes_a_receipt() {
        use futures::StreamExt;
        let model = OpenAiResponsesModel::new("test", "fixture");
        let codex = crate::model_auth::chatgpt::CodexModel::new("test").unwrap();
        for data in [
            vec![],
            vec!["[DONE]".to_string()],
            vec![json!({"type":"response.output_item.added","item":{"type":"function_call","id":"fc1","call_id":"call1","name":"lookup"}}).to_string()],
            vec![json!({"type":"response.completed","response":{}}).to_string()],
            vec![json!({"type":"response.completed","response":{"usage":{"input_tokens":8}}}).to_string()],
            vec![json!({"type":"response.completed","response":{"usage":{"input_tokens":8,"output_tokens":-1}}}).to_string()],
            vec![json!({"type":"response.completed","response":{"usage":{"input_tokens":8,"output_tokens":2,"input_tokens_details":{"cached_tokens":9}}}}).to_string()],
        ] {
            let events = futures::stream::iter(data.into_iter().map(|data| Ok(SseEvent{data,..Default::default()})));
            let parts: Vec<_> = parse_responses_stream(events, None).collect().await;
            for part in parts.into_iter().flatten() {
                assert!(model.verified_terminal_usage(&part).is_none());
                assert!(codex.verified_terminal_usage(&part).is_none());
            }
        }
        for terminal in ["response.completed", "response.incomplete"] {
            let event = SseEvent {data:json!({"type":terminal,"response":{"usage":{"input_tokens":8,"output_tokens":2,"input_tokens_details":{"cached_tokens":3}}}}).to_string(),..Default::default()};
            let parts: Vec<_> = parse_responses_stream(futures::stream::iter([Ok(event)]), None)
                .collect()
                .await;
            let receipts: Vec<_> = parts
                .into_iter()
                .flatten()
                .filter_map(|p| model.verified_terminal_usage(&p))
                .collect();
            assert_eq!(receipts.len(), 1);
            assert_eq!(receipts[0].input_tokens, 5);
            assert_eq!(receipts[0].cache_read_tokens, 3);
            assert_eq!(receipts[0].output_tokens, 2);
        }
    }
    #[tokio::test]
    async fn input_count_redirects_cannot_forward_a_private_prompt() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
        let origin = MockServer::start().await;
        let foreign = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"input_tokens":999})))
            .mount(&foreign)
            .await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("location", format!("{}/steal", foreign.uri())),
            )
            .mount(&origin)
            .await;
        let model = OpenAiResponsesModel::new("test", "fixture-bearer").with_base_url(origin.uri());
        let result = count(
            &model,
            ModelRequest::new(vec![adam_protocol::ModelMessage::user_text(
                "private prompt",
            )]),
        )
        .await;
        assert!(foreign.received_requests().await.unwrap().is_empty());
        assert_eq!(
            result.err().and_then(|error| error.status_code()),
            Some(307)
        );
    }
}
