//! GenerateContent regressions from vercel/ai#21267, #21402, #21459, #22209, #22394, #21989.
#![allow(clippy::result_large_err)]
use adam_definitions::agent::Reasoning;
use adam_model::providers::GoogleModel;
use adam_model::{ModelRequest, ResponseFormat, ToolChoice, ToolSpec};
use adam_protocol::ModelMessage;
use serde_json::json;

fn request(messages: serde_json::Value) -> ModelRequest {
    ModelRequest::new(serde_json::from_value(messages).unwrap())
}

#[test]
fn function_results_preserve_errors_denials_and_schema_references() {
    let request = request(
        json!([{"role":"user","content":"look"},{"role":"tool","content":[
            {"type":"tool-result","toolCallId":"a","toolName":"lookup","output":{"type":"error-json","value":{"why":"failed"}}},
            {"type":"tool-result","toolCallId":"b","toolName":"lookup","output":{"type":"execution-denied","reason":"no"}},
            {"type":"tool-result","toolCallId":"c","toolName":"schema","output":{"type":"json","value":{"nested":[{"$ref":"#/$defs/a"}]}}}
        ]}]),
    );
    let body = GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&request)
        .unwrap();
    let parts = &body["contents"][1]["parts"];
    assert_eq!(
        parts[0]["functionResponse"]["response"],
        json!({"name":"lookup","error":{"why":"failed"}})
    );
    assert_eq!(parts[1]["functionResponse"]["response"]["error"], "no");
    assert_eq!(
        parts[2]["functionResponse"]["response"]["content"],
        json!({"nested":[{"$ref":"#/$defs/a"}]}).to_string()
    );
}

#[test]
fn code_execution_replays_provider_wire_parts() {
    let request = request(json!([{"role":"assistant","content":[
        {"type":"tool-call","toolCallId":"c","toolName":"code_execution","input":{"language":"PYTHON","code":"print(1)"},"providerExecuted":true},
        {"type":"tool-result","toolCallId":"c","toolName":"code_execution","output":{"type":"json","value":{"outcome":"OUTCOME_OK","output":"1"}}}
    ]}]));
    let body = GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(
        body["contents"][0]["parts"],
        json!([{"executableCode":{"language":"PYTHON","code":"print(1)"}},{"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"1"}}])
    );
}

#[test]
fn vertex_preserves_literal_gcs_files_and_omits_function_ids() {
    let url = "gs://bucket/a b#c?x%20.pdf";
    let request = request(
        json!([{"role":"user","content":[{"type":"file","data":{"type":"url","url":url},"mediaType":"application/pdf"}]},{"role":"tool","content":[{"type":"tool-result","toolCallId":"a","toolName":"read","output":{"type":"content","value":[{"type":"file-data","data":url,"mediaType":"application/pdf"}]}}]}]),
    );
    let body = GoogleModel::new(
        "projects/p/locations/us/publishers/google/models/gemini-4-argon",
        "fixture",
    )
    .with_vertex_base_url("https://example.test/v1")
    .build_body(&request)
    .unwrap();
    assert_eq!(body["contents"][0]["parts"][0]["fileData"]["fileUri"], url);
    let response = &body["contents"][1]["parts"][0]["functionResponse"];
    assert!(response.get("id").is_none());
    assert_eq!(response["parts"][0]["fileData"]["fileUri"], url);
}

#[test]
fn regional_and_forward_models_use_current_mutually_exclusive_thinking() {
    for id in [
        "us.gemini-4-argon",
        "projects/p/locations/us/models/gemini-3.8-flash",
        "gemini-flash-latest",
    ] {
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
        request.reasoning = Some(Reasoning::None);
        let model = GoogleModel::new(id, "fixture");
        let body = model.build_body(&request).unwrap();
        assert!(
            body["generationConfig"]["thinkingConfig"]
                .get("thinkingBudget")
                .is_none()
        );
        request.provider_options =
            json!({"google":{"thinkingConfig":{"thinkingBudget":500,"includeThoughts":true}}})
                .as_object()
                .cloned();
        let body = model.build_body(&request).unwrap();
        assert_eq!(
            body["generationConfig"]["thinkingConfig"],
            json!({"thinkingBudget":500,"includeThoughts":true})
        );
    }
}

#[test]
fn json_response_with_forced_tools_uses_a_collision_free_response_tool() {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("answer")]);
    request.tools = vec![ToolSpec::function(
        "json",
        None,
        json!({"type":"object"}).as_object().unwrap().clone(),
    )];
    request.tool_choice = Some(ToolChoice::Required);
    request.response_format = Some(ResponseFormat::Json {
        schema: Some(
            json!({"type":"object","properties":{"answer":{"type":"string"}}})
                .as_object()
                .unwrap()
                .clone(),
        ),
        name: None,
        description: None,
    });
    let body = GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&request)
        .unwrap();
    assert!(body["generationConfig"].get("responseMimeType").is_none());
    assert_eq!(
        body["tools"][0]["functionDeclarations"][1]["name"],
        "json_1"
    );
    assert_eq!(body["toolConfig"]["functionCallingConfig"]["mode"], "ANY");
}

#[test]
fn signatures_keep_parallel_call_rules_and_cross_namespace_replay() {
    let request = request(json!([{"role":"assistant","content":[
        {"type":"reasoning","text":"thought","providerOptions":{"vertex":{"thoughtSignature":"sig_r"}}},
        {"type":"tool-call","toolCallId":"a","toolName":"one","input":{},"providerOptions":{"google":{"thoughtSignature":"sig_a"}}},
        {"type":"tool-call","toolCallId":"b","toolName":"two","input":{}}
    ]}]));
    let body = GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&request)
        .unwrap();
    let parts = &body["contents"][0]["parts"];
    assert_eq!(
        parts[0],
        json!({"text":"thought","thought":true,"thoughtSignature":"sig_r"})
    );
    assert_eq!(parts[1]["thoughtSignature"], "sig_a");
    assert!(parts[2].get("thoughtSignature").is_none());
}

#[test]
fn code_execution_accepts_serialized_input_and_strips_unknown_schema_fields() {
    let req = request(json!([{"role":"assistant","content":[
        {"type":"tool-call","toolCallId":"c","toolName":"code_execution","input":"{\"language\":\"PYTHON\",\"code\":\"print(1)\",\"ignored\":true}","providerExecuted":true},
        {"type":"tool-result","toolCallId":"c","toolName":"code_execution","output":{"type":"json","value":{"outcome":"OUTCOME_OK","output":"1","ignored":true}}}
    ]}]));
    let body = GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&req)
        .unwrap();
    assert_eq!(
        body["contents"][0]["parts"],
        json!([{"executableCode":{"language":"PYTHON","code":"print(1)"}},{"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"1"}}])
    );
}

#[test]
fn legacy_tool_media_uses_top_level_parts_and_modern_media_is_nested() {
    let req = request(
        json!([{"role":"tool","content":[{"type":"tool-result","toolCallId":"c","toolName":"render","output":{"type":"content","value":[{"type":"text","text":"caption"},{"type":"media","data":"YQ==","mediaType":"image/png"}]}}]}]),
    );
    let body = GoogleModel::new("gemini-2.5-pro", "fixture")
        .build_body(&req)
        .unwrap();
    assert_eq!(
        body["contents"][0]["parts"],
        json!([
            {"functionResponse":{"id":"c","name":"render","response":{"name":"render","content":"caption"}}},
            {"inlineData":{"mimeType":"image/png","data":"YQ=="}},
            {"text":"Tool executed successfully and returned this image as a response"}
        ])
    );
    let modern = GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&req)
        .unwrap();
    assert_eq!(
        modern["contents"][0]["parts"][0]["functionResponse"]["parts"][0],
        json!({"inlineData":{"mimeType":"image/png","data":"YQ=="}})
    );
}

#[test]
fn response_schema_sanitizes_only_schema_nodes_and_can_be_disabled() {
    let mut req = ModelRequest::new(vec![ModelMessage::user_text("json")]);
    req.response_format=Some(ResponseFormat::Json {schema:Some(json!({"type":"object","properties":{"x":{"const":"a"}},"default":{"const":"preserve"}}).as_object().unwrap().clone()),name:None,description:None});
    let model = GoogleModel::new("gemini-4-argon", "fixture");
    let body = model.build_body(&req).unwrap();
    assert_eq!(
        body["generationConfig"]["responseJsonSchema"]["properties"]["x"],
        json!({"enum":["a"]})
    );
    assert_eq!(
        body["generationConfig"]["responseJsonSchema"]["default"],
        json!({"const":"preserve"})
    );
    req.provider_options = json!({"google":{"structuredOutputs":false}})
        .as_object()
        .cloned();
    let body = model.build_body(&req).unwrap();
    assert_eq!(
        body["generationConfig"]["responseMimeType"],
        "application/json"
    );
    assert!(body["generationConfig"].get("responseJsonSchema").is_none());
}

#[test]
fn modern_reasoning_minima_compare_integer_version_components() {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
    request.reasoning = Some(Reasoning::None);
    for (id, level) in [
        ("us.gemini-3.10-flash", "low"),
        ("gemini-4.0-flash", "low"),
        ("gemini-3.7-flash-lite", "minimal"),
        ("gemini-3.6-flash", "minimal"),
        ("gemini-20-pro", "low"),
        ("gemini-future-pro", "minimal"),
    ] {
        assert_eq!(
            GoogleModel::new(id, "fixture")
                .build_body(&request)
                .unwrap()["generationConfig"]["thinkingConfig"]["thinkingLevel"],
            level,
            "{id}"
        );
    }
}

#[test]
fn invalid_thinking_and_unimplemented_vertex_partial_streaming_fail_before_http() {
    for thinking in [
        json!({"thinkingBudget":-2}),
        json!({"thinkingBudget":0.1}),
        json!({"thinkingLevel":"max"}),
        json!({"includeThoughts":"true"}),
        json!({"thinkingLevel":"low","thinkingBudget":500}),
    ] {
        let mut request = ModelRequest::new(vec![]);
        request.provider_options = json!({"google":{"thinkingConfig":thinking}})
            .as_object()
            .cloned();
        assert!(
            GoogleModel::new("gemini-4-argon", "fixture")
                .build_body(&request)
                .is_err()
        );
    }
    let mut request = ModelRequest::new(vec![]);
    request.provider_options = json!({"googleVertex":{"streamFunctionCallArguments":true}})
        .as_object()
        .cloned();
    assert!(
        GoogleModel::new("gemini-4-argon", "fixture")
            .with_vertex_base_url("https://example.test")
            .build_body(&request)
            .is_err()
    );
}

#[test]
fn standalone_empty_signed_text_and_reasoning_are_retained_on_replay() {
    let request = request(json!([{"role":"assistant","content":[
        {"type":"text","text":"","providerOptions":{"google":{"thoughtSignature":"empty-text"}}},
        {"type":"reasoning","text":"","providerOptions":{"google":{"thoughtSignature":"empty-thought"}}}
    ]}]));
    let body = GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(
        body["contents"][0]["parts"],
        json!([
            {"text":"","thoughtSignature":"empty-text"},
            {"text":"","thought":true,"thoughtSignature":"empty-thought"}
        ])
    );
}
