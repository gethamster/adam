//! AI #22497/#22523/#22525: future Moonshot IDs preserve strict structured output.
#![allow(clippy::result_large_err)]
use adam_model::providers::OpenAiChatModel;
use adam_model::{LanguageModel, ModelRequest, ResponseFormat, ToolSpec};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn request(schema: Option<Value>) -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Produce JSON")]);
    request.response_format = Some(ResponseFormat::Json {
        schema: schema.map(|v| v.as_object().unwrap().clone()),
        name: Some("response".into()),
        description: None,
    });
    request.provider_options = json!({"moonshotai":{"stream":false}}).as_object().cloned();
    request
}
fn model(id: &str) -> OpenAiChatModel {
    OpenAiChatModel::new(id, "fixture").with_provider("moonshotai.chat", "moonshotai")
}
#[tokio::test]
async fn unknown_and_future_models_keep_requested_json_schema_and_strict_default() {
    let server = MockServer::start().await;
    for id in ["custom-model-id", "moonshot-v2", "kimi-next"] {
        for strict in [None, Some(false), Some(true)] {
            server.reset().await;
            Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"choices":[{"message":{"role":"assistant","content":"{\"ok\":true}"},"finish_reason":"stop"}]}))).mount(&server).await;
            let schema = json!({"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"ok":{"type":"boolean"}}});
            let mut req = request(Some(schema.clone()));
            if let Some(strict) = strict {
                req.provider_options.as_mut().unwrap()["moonshotai"]["strictJsonSchema"] =
                    json!(strict);
            }
            let result = model(id)
                .with_base_url(server.uri())
                .generate(req)
                .await
                .unwrap();
            assert!(result.warnings.is_empty());
            let calls = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert_eq!(body["model"], id);
            assert_eq!(body["response_format"]["type"], "json_schema");
            assert_eq!(
                body["response_format"]["json_schema"]["strict"],
                strict.unwrap_or(true)
            );
            assert_eq!(
                body["response_format"]["json_schema"]["schema"]["properties"],
                schema["properties"]
            );
            assert!(
                body["response_format"]["json_schema"]["schema"]
                    .get("$schema")
                    .is_none()
            );
            assert!(body.get("strictJsonSchema").is_none());
        }
    }
}
#[test]
fn mfjs_schema_dependencies_preserve_authored_values_and_normalize_provider_copies() {
    let schema = json!({"type":"object","properties":{"tuple":{"type":"array","prefixItems":[{"type":"boolean"}],"items":[{"type":"string"},{"type":"number"}],"minItems":3,"maxItems":3},"branch":{"type":"object","anyOf":[{"properties":{"city":{"type":"string"}}},{"type":"null"}]},"unchanged":{"oneOf":[{"type":"string"},{"type":"number"}],"default":{"items":[{"type":"string"}]}}}});
    let mut req = request(Some(schema.clone()));
    req.tools = vec![ToolSpec::function(
        "validate",
        None,
        schema.as_object().unwrap().clone(),
    )];
    let body = model("kimi-next").build_body(&req).unwrap();
    for projected in [
        &body["response_format"]["json_schema"]["schema"],
        &body["tools"][0]["function"]["parameters"],
    ] {
        let tuple = &projected["properties"]["tuple"];
        assert!(tuple.get("items").is_none());
        assert_eq!(
            tuple["prefixItems"],
            json!([{"type":"boolean"},{"type":"string"},{"type":"number"}])
        );
        assert_eq!(tuple["minItems"], 3);
        assert!(projected["properties"]["branch"].get("type").is_none());
        assert_eq!(
            projected["properties"]["branch"]["anyOf"][0]["type"],
            "object"
        );
        assert_eq!(
            projected["properties"]["branch"]["anyOf"][1]["type"],
            "null"
        );
        assert_eq!(
            projected["properties"]["unchanged"],
            schema["properties"]["unchanged"]
        );
    }
    assert_eq!(
        serde_json::to_value(req.tools[0].input_schema().unwrap()).unwrap(),
        schema
    );
    assert!(
        matches!(req.response_format,Some(ResponseFormat::Json{schema:Some(ref original),..}) if original==schema.as_object().unwrap())
    );
    let generic = OpenAiChatModel::new("kimi-next", "fixture")
        .with_provider("compatible", "compatible")
        .build_body(&req)
        .unwrap();
    assert_eq!(generic["response_format"]["json_schema"]["strict"], false);
    assert_eq!(generic["response_format"]["json_schema"]["schema"], schema);
}
#[test]
fn schema_free_json_remains_object_mode_and_invalid_moonshot_schema_options_fail() {
    let body = model("custom-model-id").build_body(&request(None)).unwrap();
    assert_eq!(body["response_format"], json!({"type":"json_object"}));
    for schema in [json!({"type":"array"}), json!({"properties":{}})] {
        assert!(
            model("custom-model-id")
                .build_body(&request(Some(schema)))
                .is_err()
        );
    }
    for strict in [json!("true"), json!(null), json!([])] {
        let mut req = request(Some(json!({"type":"object"})));
        req.provider_options.as_mut().unwrap()["moonshotai"]["strictJsonSchema"] = strict;
        assert!(model("custom-model-id").build_body(&req).is_err());
    }
}
