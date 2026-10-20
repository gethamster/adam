//! Portable JSON Schema regressions from vercel/ai#21037 and #21678.
#![allow(clippy::result_large_err)]
use adam_model::providers::{OpenAiChatModel, OpenAiResponsesModel};
use adam_model::{LanguageModel, ModelRequest, ModelStreamPart, ResponseFormat, ToolSpec};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn request(schema: Value) -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("generate")]);
    let schema = schema.as_object().unwrap().clone();
    request.tools = vec![ToolSpec::function("validate", None, schema.clone())];
    request.response_format = Some(ResponseFormat::Json {
        schema: Some(schema),
        name: None,
        description: None,
    });
    request
}

fn wire_schemas(request: &ModelRequest) -> Vec<Value> {
    let chat = OpenAiChatModel::new("fixture", "fixture")
        .build_body(request)
        .unwrap();
    let responses = OpenAiResponsesModel::new("fixture", "fixture")
        .build_body(request)
        .unwrap();
    vec![
        chat["tools"][0]["function"]["parameters"].clone(),
        chat["response_format"]["json_schema"]["schema"].clone(),
        responses["tools"][0]["parameters"].clone(),
        responses["text"]["format"]["schema"].clone(),
    ]
}

#[test]
fn unsupported_patterns_are_removed_without_changing_authored_schema_or_data() {
    let original = json!({"type":"object","properties":{"email":{"type":"string","pattern":"^(?!\\.)[^@]+@.+$"}},"default":{"pattern":"(?=literal)"},"propertyNames":{"type":"string","minLength":1}});
    let request = request(original.clone());
    for schema in wire_schemas(&request) {
        assert!(schema["properties"]["email"].get("pattern").is_none());
        assert!(schema.get("propertyNames").is_none());
        assert_eq!(schema["default"], original["default"]);
    }
    assert_eq!(
        serde_json::to_value(request.tools[0].input_schema().unwrap()).unwrap(),
        original
    );
}

#[test]
fn supported_patterns_and_regex_literals_are_preserved() {
    for pattern in [r"^[A-Z]+$", r"\(\?=literal", r"[(?=)]", r"(?:hello)"] {
        for schema in wire_schemas(&request(
            json!({"type":"object","properties":{"value":{"type":"string","pattern":pattern}}}),
        )) {
            assert_eq!(schema["properties"]["value"]["pattern"], pattern);
        }
    }
}

#[test]
fn recursive_singleton_references_are_rewritten_and_root_objects_expanded() {
    let original = json!({"allOf":[{"$ref":"#/$defs/node~1name"}],"$defs":{"node/name":{"type":"object","properties":{"next":{"allOf":[{"$ref":"#/$defs/node~1name"}]}}}}});
    for schema in wire_schemas(&request(original)) {
        assert_eq!(schema["type"], "object");
        assert!(schema.get("allOf").is_none());
        assert_eq!(schema["properties"]["next"]["$ref"], "#/$defs/node~1name");
        assert!(schema["properties"]["next"].get("allOf").is_none());
    }
    let intersection = json!({"allOf":[{"type":"string"},{"minLength":1}]});
    for schema in wire_schemas(&request(intersection.clone())) {
        assert_eq!(schema, intersection);
    }
}

#[test]
fn non_string_property_name_constraints_are_rejected() {
    let request = request(json!({"type":"object","propertyNames":false}));
    assert!(
        OpenAiChatModel::new("fixture", "fixture")
            .build_body(&request)
            .is_err()
    );
    assert!(
        OpenAiResponsesModel::new("fixture", "fixture")
            .build_body(&request)
            .is_err()
    );
}

#[tokio::test]
async fn removed_constraints_have_explicit_stream_warnings() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "data: {\"type\":\"response.completed\",\"response\":{}}\n\n",
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let request = request(
        json!({"type":"object","properties":{"value":{"type":"string","pattern":"(?=required)"}}}),
    );
    let parts = OpenAiResponsesModel::new("fixture", "fixture")
        .with_base_url(server.uri())
        .stream(request)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(&parts[0],Ok(ModelStreamPart::StreamStart { warnings }) if warnings.iter().any(|w|w.contains("pattern") && w.contains("not enforce")))
    );
}

#[test]
fn unrelated_gateway_providers_keep_their_own_schema_constraints() {
    let schema = json!({"type":"object","propertyNames":{"type":"string"},"properties":{"value":{"type":"string","pattern":"(?=required)"}}});
    let body = OpenAiChatModel::new("another-provider/model", "fixture")
        .with_provider("gateway", "gateway")
        .build_body(&request(schema.clone()))
        .unwrap();
    assert_eq!(body["tools"][0]["function"]["parameters"], schema);
}

#[tokio::test]
async fn codex_subscription_preserves_schema_compatibility_warnings() {
    use adam_model::model_auth::{chatgpt::model::CodexModel, transport::ModelAuth};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "data: {\"type\":\"response.completed\",\"response\":{}}\n\n",
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let request = request(
        json!({"type":"object","properties":{"value":{"type":"string","pattern":"(?=required)"}}}),
    );
    let model = CodexModel::new("gpt-6.1-sol")
        .unwrap()
        .with_auth(ModelAuth::ApiKey("fixture".into()))
        .with_endpoint(server.uri());
    let parts = model
        .stream(request)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(&parts[0],Ok(ModelStreamPart::StreamStart { warnings }) if warnings.iter().any(|w|w.contains("pattern") && w.contains("not enforce")))
    );
}
