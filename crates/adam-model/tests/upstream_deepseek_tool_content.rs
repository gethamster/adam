//! AI #21177: source-derived DeepSeek tool image and lossless non-image defaults.
#![allow(clippy::result_large_err)]
use adam_model::providers::DeepSeekModel;
use adam_model::{LanguageModel, ModelRequest};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn request(parts: Value) -> ModelRequest {
    ModelRequest::new(serde_json::from_value(json!([{"role":"tool","content":[{"type":"tool-result","toolCallId":"call-1","toolName":"inspectImage","output":{"type":"content","value":parts}}]}])).unwrap())
}
fn response(stream: bool) -> ResponseTemplate {
    if stream {
        ResponseTemplate::new(200).set_body_raw("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n","text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(json!({"id":"response-1","model":"deepseek-flash","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}))
    }
}
#[test]
fn non_image_content_remains_complete_json_instead_of_flattened_text() {
    let parts = json!([{"type":"text","text":"It is sunny today"}]);
    let body = DeepSeekModel::new("deepseek-chat", "fixture")
        .build_body(&request(parts.clone()))
        .unwrap();
    assert_eq!(body["messages"][0]["content"], json!(parts.to_string()));
}
#[tokio::test]
async fn actual_json_and_sse_requests_preserve_inline_url_detail_and_provider_reference() {
    let server = MockServer::start().await;
    for streaming in [false, true] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(response(streaming))
            .mount(&server)
            .await;
        let model = DeepSeekModel::new("deepseek-flash", "fixture").with_base_url(server.uri());
        let req = request(json!([
            {"type":"text","text":"Screenshot captured."},
            {"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":"image/png"},
            {"type":"file","data":{"type":"url","url":"https://example.com/image.webp"},"mediaType":"image/webp","providerOptions":{"deepseek":{"imageDetail":"low"}}},
            {"type":"file","data":{"type":"reference","reference":{"deepseek":"file-api-deepseek","openai":"file-openai"}},"mediaType":"image/png"}
        ]));
        if streaming {
            model.generate(req).await.unwrap();
        } else {
            model.generate_nonstream(req).await.unwrap();
        }
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 1);
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([
                {"type":"text","text":"Screenshot captured."},
                {"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="}},
                {"type":"image_url","image_url":{"url":"https://example.com/image.webp","detail":"low"}},
                {"type":"file","file_id":"file-api-deepseek"}
            ])
        );
    }
}

#[tokio::test]
async fn source_image_types_detail_and_incomplete_inline_signatures() {
    let server = MockServer::start().await;
    for streaming in [false, true] {
        for (media, encoded, expected) in [
            ("image/gif", "AAECAw==", "image/gif"),
            ("image/jpeg", "AAECAw==", "image/jpeg"),
            ("image/jpg", "AAECAw==", "image/jpeg"),
            ("image/png", "AAECAw==", "image/png"),
            ("image/webp", "AAECAw==", "image/webp"),
            ("image", "iVBORw==", "image/png"),
        ] {
            for detail in ["low", "high", "original", "auto"] {
                server.reset().await;
                Mock::given(method("POST"))
                    .respond_with(response(streaming))
                    .mount(&server)
                    .await;
                let model =
                    DeepSeekModel::new("deepseek-flash", "fixture").with_base_url(server.uri());
                let req = request(
                    json!([{"type":"file","data":{"type":"data","data":encoded},"mediaType":media,"providerOptions":{"deepseek":{"imageDetail":detail,"fileData":true}}}]),
                );
                if streaming {
                    model.generate(req).await.unwrap();
                } else {
                    model.generate_nonstream(req).await.unwrap();
                }
                let calls = server.received_requests().await.unwrap();
                let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
                assert_eq!(
                    body["messages"][0]["content"],
                    json!([{"type":"image_url","image_url":{"url":format!("data:{expected};base64,{encoded}"),"detail":detail}}])
                );
            }
        }
    }
}

#[tokio::test]
async fn source_unsupported_parts_warn_only_when_an_image_selects_structured_content() {
    let server = MockServer::start().await;
    for streaming in [false, true] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(response(streaming))
            .mount(&server)
            .await;
        let model = DeepSeekModel::new("deepseek-flash", "fixture").with_base_url(server.uri());
        let req = request(json!([
            {"type":"text","text":"before"},
            {"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":"image/png"},
            {"type":"file","data":{"type":"data","data":"JVBERg=="},"mediaType":"application/pdf"},
            {"type":"file","data":{"type":"text","text":"not inline"},"mediaType":"image/png"},
            {"type":"text","text":"after"}
        ]));
        let result = if streaming {
            model.generate(req).await.unwrap()
        } else {
            model.generate_nonstream(req).await.unwrap()
        };
        assert_eq!(result.warnings.len(), 2);
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([
                {"type":"text","text":"before"},
                {"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="}},
                {"type":"text","text":"after"}
            ])
        );
    }
}

#[tokio::test]
async fn invalid_options_media_references_and_url_lengths_fail_before_http() {
    let server = MockServer::start().await;
    let mut cases = Vec::new();
    for invalid in [
        json!({"imageDetail":null}),
        json!({"imageDetail":"bad"}),
        json!({"fileData":false}),
        json!({"fileData":null}),
        json!(false),
    ] {
        cases.push(json!({"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":"image/png","providerOptions":{"deepseek":invalid}}));
    }
    for media in [
        "image/tiff",
        "image/bmp",
        "image/avif",
        "image/heic",
        "image/unknown",
    ] {
        cases.push(
            json!({"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":media}),
        );
    }
    cases.extend([
        json!({"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":"image/*"}),
        json!({"type":"file","data":{"type":"url","url":"https://example.invalid/image"},"mediaType":"image"}),
        json!({"type":"file","data":{"type":"url","url":"not a URL"},"mediaType":"image/png"}),
        json!({"type":"file","data":{"type":"url","url":format!("https://example.invalid/{}", "x".repeat(8192))},"mediaType":"image/png"}),
        json!({"type":"file","data":{"type":"reference","reference":{"openai":"other-provider"}},"mediaType":"image/png"}),
        json!({"type":"file","data":{"type":"reference","reference":{"deepseek":""}},"mediaType":"image/png"}),
    ]);
    let model = DeepSeekModel::new("deepseek-flash", "fixture").with_base_url(server.uri());
    for streaming in [false, true] {
        for part in &cases {
            let req = request(json!([part]));
            let result = if streaming {
                model.generate(req).await
            } else {
                model.generate_nonstream(req).await
            };
            assert!(result.is_err(), "{part}");
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
}

#[test]
fn reference_short_circuit_and_azure_namespace_remain_source_specific() {
    let reference = json!({"type":"file","data":{"type":"reference","reference":{"deepseek":"correct","azure":"wrong"}},"mediaType":"image/not-validated-for-reference","providerOptions":{"deepseek":{"imageDetail":false}}});
    let body = DeepSeekModel::new("deepseek-flash", "fixture")
        .build_body(&request(json!([reference])))
        .unwrap();
    assert_eq!(
        body["messages"][0]["content"],
        json!([{"type":"file","file_id":"correct"}])
    );
    let part = json!({"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":"image/png","providerOptions":{"azure":{"imageDetail":"high"},"deepseek":{"imageDetail":"low"}}});
    let body = DeepSeekModel::azure("deployment", "fixture", "http://example.invalid")
        .build_body(&request(json!([part])))
        .unwrap();
    assert_eq!(
        body["messages"][0]["content"][0]["image_url"]["detail"],
        "high"
    );
    let base = "https://example.invalid/";
    let accepted = format!("{base}{}", "x".repeat(8192 - base.len()));
    let part = json!({"type":"file","data":{"type":"url","url":accepted},"mediaType":"image/png"});
    let body = DeepSeekModel::new("deepseek-flash", "fixture")
        .build_body(&request(json!([part])))
        .unwrap();
    assert_eq!(
        body["messages"][0]["content"][0]["image_url"]["url"]
            .as_str()
            .unwrap()
            .len(),
        8192
    );
}

#[tokio::test]
async fn nullish_namespace_is_absent_but_null_option_fields_remain_invalid() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for azure in [false, true] {
            server.reset().await;
            Mock::given(method("POST"))
                .respond_with(response(stream))
                .mount(&server)
                .await;
            let namespace = if azure { "azure" } else { "deepseek" };
            let model = if azure {
                DeepSeekModel::azure("deployment", "fixture", server.uri())
            } else {
                DeepSeekModel::new("deepseek-flash", "fixture").with_base_url(server.uri())
            };
            let req = request(
                json!([{"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":"image/png","providerOptions":{namespace:null}}]),
            );
            if stream {
                model.generate(req).await.unwrap();
            } else {
                model.generate_nonstream(req).await.unwrap();
            }
            let calls = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert_eq!(
                body["messages"][0]["content"],
                json!([{"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="}}])
            );
        }
    }
}
