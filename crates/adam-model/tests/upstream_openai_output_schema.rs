//! Output-schema registration before history-tool omission (vercel/ai#23291).
use adam_model::providers::{
    AzureAuthentication, AzureOpenAiProvider, AzureProviderSettings, OpenAiResponsesModel,
};
use adam_model::{LanguageModel, ModelRequest};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn request(
    output: Value,
    schema: Value,
    omit: bool,
    azure: bool,
    stream: bool,
    store: bool,
) -> ModelRequest {
    let mut req=ModelRequest::new(serde_json::from_value(json!([{"role":"tool","content":[{"type":"tool-result","toolCallId":"call","toolName":"loaded","output":output}]}])).unwrap());
    req.tools=serde_json::from_value(json!([{"type":"function","name":"loaded","input_schema":{"type":"object"},"provider_options":{"openai":{"outputSchema":schema,"omitFromRequestTools":omit}}}])).unwrap();
    req.provider_options = serde_json::from_value(
        json!({(if azure{"azure"}else{"openai"}):{"stream":stream,"store":store}}),
    )
    .unwrap();
    req
}
async fn send(
    server: &MockServer,
    azure: bool,
    stream: bool,
    req: ModelRequest,
) -> Result<(Value, Vec<String>), String> {
    server.reset().await;
    let reply = if stream {
        ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n","text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(
            json!({"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}),
        )
    };
    Mock::given(method("POST"))
        .respond_with(reply)
        .mount(server)
        .await;
    let result = if azure {
        AzureOpenAiProvider::new(
            AzureProviderSettings {
                base_url: Some(server.uri()),
                ..Default::default()
            },
            AzureAuthentication::ApiKey("fixture".into()),
        )
        .unwrap()
        .responses("deployment", None)
        .unwrap()
        .generate(req)
        .await
    } else {
        OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .with_base_url(server.uri())
            .generate(req)
            .await
    }
    .map_err(|e| e.to_string())?;
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    Ok((calls[0].body_json().unwrap(), result.warnings))
}

#[tokio::test]
async fn schema_bound_scalar_results_stay_json_encoded_even_when_the_function_is_omitted() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            for store in [false, true] {
                for omit in [false, true] {
                    for (output, expected) in [
                        (
                            json!({"type":"text","value":"raw\n\"quoted\""}),
                            json!("\"raw\\n\\\"quoted\\\"\""),
                        ),
                        (
                            json!({"type":"json","value":{"ok":true}}),
                            json!("{\"ok\":true}"),
                        ),
                        (
                            json!({"type":"error-text","value":"failed"}),
                            json!("{\"error\":\"failed\"}"),
                        ),
                        (
                            json!({"type":"error-json","value":{"code":1}}),
                            json!("{\"error\":{\"code\":1}}"),
                        ),
                        (
                            json!({"type":"execution-denied","reason":"declined"}),
                            json!("\"declined\""),
                        ),
                        (
                            json!({"type":"execution-denied"}),
                            json!("\"Tool call execution denied.\""),
                        ),
                    ] {
                        let req =
                            request(output, json!({"type":"string"}), omit, azure, stream, store);
                        let original = serde_json::to_value(&req.tools).unwrap();
                        let (body, _) = send(&server, azure, stream, req.clone()).await.unwrap();
                        assert_eq!(body["input"][0]["output"], expected);
                        if omit {
                            assert_eq!(body["tools"], json!([]));
                        } else {
                            assert_eq!(body["tools"][0]["output_schema"], json!({"type":"string"}));
                        }
                        assert_eq!(serde_json::to_value(&req.tools).unwrap(), original);
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn declared_output_schemas_use_existing_normalization_and_preserve_authored_schema() {
    let server = MockServer::start().await;
    let schema = json!({"type":"object","propertyNames":{"type":"string"},"properties":{"value":{"type":"string","pattern":"^(?=X)X"}}});
    for azure in [false, true] {
        for stream in [false, true] {
            let req = request(
                json!({"type":"json","value":{}}),
                schema.clone(),
                false,
                azure,
                stream,
                false,
            );
            let before = serde_json::to_value(&req.tools).unwrap();
            let (body, warnings) = send(&server, azure, stream, req.clone()).await.unwrap();
            let projected = &body["tools"][0]["output_schema"];
            assert_eq!(projected["type"], "object");
            assert!(projected.get("propertyNames").is_none());
            assert!(projected["properties"]["value"].get("pattern").is_none());
            assert!(warnings.iter().any(|v| v.contains("propertyNames")));
            assert!(warnings.iter().any(|v| v.contains("lookaround")));
            assert_eq!(serde_json::to_value(&req.tools).unwrap(), before);
        }
    }
    let schema = json!({"allOf":[{"$ref":"#/$defs/node"}],"$defs":{"node":{"type":"object","properties":{"next":{"allOf":[{"$ref":"#/$defs/node"}]}}}}});
    let (body, _) = send(
        &server,
        false,
        false,
        request(
            json!({"type":"json","value":{}}),
            schema,
            false,
            false,
            false,
            false,
        ),
    )
    .await
    .unwrap();
    assert_eq!(body["tools"][0]["output_schema"]["type"], "object");
    assert_eq!(
        body["tools"][0]["output_schema"]["properties"]["next"]["$ref"],
        "#/$defs/node"
    );
}

#[tokio::test]
async fn omitted_schema_is_registered_before_the_declaration_normalizer_is_skipped() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            let schema = json!({"type":"object","propertyNames":false});
            let result = send(
                &server,
                azure,
                stream,
                request(
                    json!({"type":"text","value":"found"}),
                    schema.clone(),
                    false,
                    azure,
                    stream,
                    false,
                ),
            )
            .await;
            assert!(result.is_err());
            assert!(server.received_requests().await.unwrap().is_empty());
            let (body, warnings) = send(
                &server,
                azure,
                stream,
                request(
                    json!({"type":"text","value":"found"}),
                    schema,
                    true,
                    azure,
                    stream,
                    false,
                ),
            )
            .await
            .unwrap();
            assert_eq!(body["tools"], json!([]));
            assert_eq!(body["input"][0]["output"], "\"found\"");
            assert!(warnings.is_empty());
        }
    }
}

#[tokio::test]
async fn schema_registration_is_function_openai_owned_and_null_preserves_plain_text() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for schema in [Value::Null, json!({})] {
            let mut req = request(
                json!({"type":"text","value":"raw"}),
                schema.clone(),
                true,
                azure,
                false,
                false,
            );
            if !schema.is_null() {
                *req.tools[0].provider_options_mut() = serde_json::from_value(
                    json!({"azure":{"outputSchema":schema},"openai":{"omitFromRequestTools":true}}),
                )
                .unwrap();
            }
            let (body, _) = send(&server, azure, false, req).await.unwrap();
            assert_eq!(body["input"][0]["output"], "raw");
        }
    }
}

#[tokio::test]
async fn schema_bound_scalar_cache_metadata_uses_selected_result_namespace_without_changing_encoding()
 {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            let mut req = request(
                json!({"type":"text","value":"cached"}),
                json!({"type":"string"}),
                true,
                azure,
                stream,
                false,
            );
            let mut messages = serde_json::to_value(&req.messages).unwrap();
            messages[0]["content"][0]["providerOptions"] = json!({(if azure{"azure"}else{"openai"}):{"promptCacheBreakpoint":{"mode":"explicit"}},(if azure{"openai"}else{"azure"}):{"promptCacheBreakpoint":{"mode":"wrong"}}});
            req.messages = serde_json::from_value(messages).unwrap();
            let (body, _) = send(&server, azure, stream, req).await.unwrap();
            assert_eq!(
                body["input"][0]["output"],
                json!([{"type":"input_text","text":"\"cached\"","prompt_cache_breakpoint":{"mode":"explicit"}}])
            );
        }
    }
}

#[test]
fn responses_function_strict_preserves_explicit_true_false_and_omitted_source_default() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for strict in [None, Some(false), Some(true)] {
        let mut req = request(
            json!({"type":"json","value":{}}),
            json!({"type":"object"}),
            false,
            false,
            false,
            false,
        );
        let adam_model::ToolSpec::Function { strict: actual, .. } = &mut req.tools[0] else {
            panic!()
        };
        *actual = strict;
        assert_eq!(
            model.build_body(&req).unwrap()["tools"][0]["strict"],
            json!(strict.unwrap_or(false))
        );
    }
}

#[tokio::test]
async fn output_schema_does_not_relax_existing_tool_result_file_fence() {
    let server = MockServer::start().await;
    let output = json!({"type":"content","value":[{"type":"file","data":{"type":"reference","reference":{"openai":"PRIVATE"}},"mediaType":"application/pdf"}]});
    for azure in [false, true] {
        let result = send(
            &server,
            azure,
            false,
            request(
                output.clone(),
                json!({"type":"object"}),
                true,
                azure,
                false,
                false,
            ),
        )
        .await;
        assert!(result.is_err());
        assert!(!result.unwrap_err().contains("PRIVATE"));
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}
