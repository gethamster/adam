//! Dependency-ordered stateless/stored/continued reasoning replay contracts.
#![allow(clippy::result_large_err)]
use adam_model::ModelRequest;
use adam_model::model::SharedModel;
use adam_model::providers::{
    AzureAuthentication, AzureLanguageModelSettings, AzureOpenAiProvider, AzureProviderSettings,
    OpenAiResponsesModel,
};
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

async fn fixture(server: &MockServer, stream: bool) {
    server.reset().await;
    let response = json!({"id":"response","model":"returned","created_at":1,"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}});
    let template = if stream {
        ResponseTemplate::new(200).set_body_raw(
            format!(
                "data: {}\n\ndata: {}\n\n",
                json!({"type":"response.created","response":response}),
                json!({"type":"response.completed","response":response})
            ),
            "text/event-stream",
        )
    } else {
        ResponseTemplate::new(200).set_body_json(response)
    };
    Mock::given(method("POST"))
        .respond_with(template)
        .mount(server)
        .await;
}
fn model(server: &MockServer, azure: bool, id: &str) -> SharedModel {
    if azure {
        Arc::new(
            AzureOpenAiProvider::new(
                AzureProviderSettings {
                    base_url: Some(server.uri()),
                    ..Default::default()
                },
                AzureAuthentication::ApiKey("fixture".into()),
            )
            .unwrap()
            .responses(
                "deployment",
                Some(AzureLanguageModelSettings {
                    model_id: Some(id.into()),
                }),
            )
            .unwrap(),
        )
    } else {
        Arc::new(OpenAiResponsesModel::new(id, "fixture").with_base_url(server.uri()))
    }
}
fn request(messages: Value, azure: bool, mut options: Value, stream: bool) -> ModelRequest {
    options["stream"] = json!(stream);
    let mut request = ModelRequest::new(serde_json::from_value(messages).unwrap());
    request.provider_options = Some(serde_json::Map::from_iter([(
        if azure { "azure" } else { "openai" }.into(),
        options,
    )]));
    request
}
fn part(text: &str, id: Option<&str>, encrypted: Option<&str>, azure: bool) -> Value {
    let mut options = json!({});
    if let Some(id) = id {
        options["itemId"] = json!(id);
    }
    if let Some(encrypted) = encrypted {
        options["reasoningEncryptedContent"] = json!(encrypted);
    }
    let provider_options =
        serde_json::Map::from_iter([(if azure { "azure" } else { "openai" }.into(), options)]);
    json!({"type":"reasoning","text":text,"providerOptions":provider_options})
}
async fn body(server: &MockServer) -> Value {
    serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap()
}

#[tokio::test]
async fn no_id_encrypted_reasoning_survives_both_continuations_and_storage_modes() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            for store in [false, true] {
                for continuation in [None, Some("conversation"), Some("previousResponseId")] {
                    fixture(&server, stream).await;
                    let messages = json!([{"role":"assistant","content":[part("summary",None,Some("encrypted-a"),azure),part("",None,Some("encrypted-only"),azure),part("unsupported",None,None,azure),part("stored",Some("rs_stored"),Some("encrypted-stored"),azure)]},{"role":"user","content":"continue"}]);
                    let mut options = json!({"store":store});
                    if let Some(continuation) = continuation {
                        options[continuation] = json!("chain");
                    }
                    let request = request(messages, azure, options, stream);
                    let before = serde_json::to_value(&request.messages).unwrap();
                    let result = model(&server, azure, "gpt-6")
                        .generate(request.clone())
                        .await
                        .unwrap();
                    let input = body(&server).await["input"].as_array().unwrap().clone();
                    assert!(input.contains(&json!({"type":"reasoning","encrypted_content":"encrypted-a","summary":[{"type":"summary_text","text":"summary"}]})));
                    assert!(input.contains(&json!({"type":"reasoning","encrypted_content":"encrypted-only","summary":[]})));
                    assert!(
                        !input
                            .iter()
                            .any(|item| item.to_string().contains("unsupported"))
                    );
                    assert_eq!(
                        input
                            .iter()
                            .any(|item| item.to_string().contains("rs_stored")
                                || item.to_string().contains("encrypted-stored")),
                        continuation.is_none()
                    );
                    assert!(!result.warnings.is_empty());
                    assert_eq!(serde_json::to_value(&request.messages).unwrap(), before);
                }
            }
        }
    }
}

#[tokio::test]
async fn same_id_reasoning_groups_merge_across_text_and_stored_references_dedupe() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            for store in [false, true] {
                fixture(&server, stream).await;
                let messages = json!([{"role":"assistant","content":[part("first",Some("rs_group"),Some("old"),azure),{"type":"text","text":"middle"},part("second",Some("rs_group"),Some("new"),azure),part("",Some("rs_group"),None,azure)]},{"role":"user","content":"next"}]);
                let result = model(&server, azure, "gpt-6")
                    .generate(request(messages, azure, json!({"store":store}), stream))
                    .await
                    .unwrap();
                let input = body(&server).await["input"].as_array().unwrap().clone();
                if store {
                    assert_eq!(
                        input
                            .iter()
                            .filter(
                                |item| item["type"] == "item_reference" && item["id"] == "rs_group"
                            )
                            .count(),
                        1
                    );
                    assert!(!input.iter().any(|item| item["type"] == "reasoning"));
                } else {
                    assert_eq!(
                        input[0],
                        json!({"type":"reasoning","encrypted_content":"new","summary":[{"type":"summary_text","text":"first"},{"type":"summary_text","text":"second"}]})
                    );
                    assert_eq!(
                        input
                            .iter()
                            .filter(|item| item["type"] == "reasoning")
                            .count(),
                        1
                    );
                    assert!(!result.warnings.is_empty());
                }
                assert!(input.iter().any(|item| item["role"] == "assistant"
                    && item["content"] == json!([{"type":"output_text","text":"middle"}])));
            }
        }
    }
}

#[tokio::test]
async fn stateless_reasoning_without_encryption_warns_and_is_removed() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        fixture(&server, false).await;
        let result=model(&server,azure,"gpt-6").generate(request(json!([{"role":"assistant","content":[part("summary only",Some("rs_without_encryption"),None,azure)]},{"role":"user","content":"next"}]),azure,json!({"store":false}),false)).await.unwrap();
        assert!(
            !body(&server).await["input"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["type"] == "reasoning")
        );
        assert!(!result.warnings.is_empty());
    }
}

#[tokio::test]
async fn stored_text_reference_deduplication_respects_model_and_force_reasoning_fences() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            for (id, force, reasoning) in [
                ("gpt-4.1", None, false),
                ("gpt-6", None, true),
                ("custom-model", Some(true), true),
                ("gpt-6", Some(false), false),
            ] {
                fixture(&server, stream).await;
                let metadata = serde_json::Map::from_iter([(
                    if azure { "azure" } else { "openai" }.into(),
                    json!({"itemId":"msg_shared"}),
                )]);
                let messages = json!([{"role":"assistant","content":[{"type":"text","text":"early","providerOptions":metadata},part("reasoning",Some("rs_shared"),Some("encrypted"),azure),{"type":"text","text":"later","providerOptions":metadata},{"type":"text","text":"again","providerOptions":metadata}]},{"role":"user","content":"next"}]);
                let mut options = json!({"store":true});
                if let Some(force) = force {
                    options["forceReasoning"] = json!(force);
                }
                model(&server, azure, id)
                    .generate(request(messages, azure, options, stream))
                    .await
                    .unwrap();
                let input = body(&server).await["input"].as_array().unwrap().clone();
                assert_eq!(
                    input
                        .iter()
                        .filter(
                            |item| item["type"] == "item_reference" && item["id"] == "msg_shared"
                        )
                        .count(),
                    1
                );
                assert_eq!(
                    input.iter().any(|item| item["role"] == "assistant"
                        && item["content"] == json!([{"type":"output_text","text":"early"}])),
                    reasoning
                );
                assert!(
                    input
                        .iter()
                        .any(|item| item["type"] == "item_reference" && item["id"] == "rs_shared")
                );
            }
        }
    }
}

#[tokio::test]
async fn hosted_search_history_is_owned_by_conversations_but_plain_previous_calls_stay_paired() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            for store in [false, true] {
                fixture(&server, stream).await;
                let metadata = serde_json::Map::from_iter([(
                    if azure { "azure" } else { "openai" }.into(),
                    json!({"itemId":"ws_stored"}),
                )]);
                let messages = json!([{"role":"assistant","content":[{"type":"tool-result","toolCallId":"call_search","toolName":"search","providerOptions":metadata,"output":{"type":"json","value":{"action":{"type":"search","query":"sdk"}}}}]},{"role":"user","content":"next"}]);
                let mut req = request(
                    messages,
                    azure,
                    json!({"store":store,"conversation":"conversation-id"}),
                    stream,
                );
                req.tools=serde_json::from_value(json!([{"type":"provider","name":"search","id":"openai.web_search_preview","args":{}}])).unwrap();
                model(&server, azure, "gpt-6").generate(req).await.unwrap();
                assert_eq!(body(&server).await["input"].as_array().unwrap().len(), 1);
                fixture(&server, stream).await;
                let metadata = serde_json::Map::from_iter([(
                    if azure { "azure" } else { "openai" }.into(),
                    json!({"itemId":"fc_stored"}),
                )]);
                let messages = json!([{"role":"assistant","content":[{"type":"tool-call","toolCallId":"call_function","toolName":"lookup","input":{"x":1},"providerOptions":metadata}]},{"role":"tool","content":[{"type":"tool-result","toolCallId":"call_function","toolName":"lookup","output":{"type":"json","value":{"ok":true}}}]}]);
                let req = request(
                    messages,
                    azure,
                    json!({"store":store,"previousResponseId":"response-id"}),
                    stream,
                );
                model(&server, azure, "gpt-6").generate(req).await.unwrap();
                let input = body(&server).await["input"].as_array().unwrap().clone();
                assert_eq!(
                    input[0],
                    json!({"type":"function_call","call_id":"call_function","name":"lookup","arguments":"{\"x\":1}"})
                );
                assert_eq!(
                    input[1],
                    json!({"type":"function_call_output","call_id":"call_function","output":"{\"ok\":true}"})
                );
            }
        }
    }
}
