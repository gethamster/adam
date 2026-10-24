//! Source-derived compatible multipart tool output, pinned to AI #21857.
//! Requests use the public factory/resolver seam and local JSON/SSE HTTP only.
use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::providers::{OpenAiChatModel, OpenAiResponsesModel};
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_model::{LanguageModel, ModelRequest};
use adam_protocol::{FileData, ModelMessage, TaggedFileData, ToolContentPart, ToolResultOutput};
use base64::Engine;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn inline(bytes: &[u8]) -> Value {
    json!({"type":"data","data":base64::engine::general_purpose::STANDARD.encode(bytes)})
}

fn file(data: Value, media_type: &str) -> Value {
    json!({"type":"file","data":data,"mediaType":media_type})
}

fn descriptor(server: &MockServer, setting: Option<Value>) -> ModelInstance {
    let mut options = json!({});
    if let Some(setting) = setting {
        options["supportsMultiPartToolContent"] = setting;
    }
    ModelInstance {
        provider: "fixture".into(),
        model_id: "model-name-does-not-imply-capability".into(),
        base_url: Some(server.uri()),
        api_key_env: None,
        api: Some(ModelApi::ChatCompletions),
        provider_options: serde_json::from_value(json!({"fixture":options})).unwrap(),
    }
}

fn request(output: Value, stream: bool) -> ModelRequest {
    let mut request = ModelRequest::new(
        serde_json::from_value(json!([{"role":"tool","content":[{
            "type":"tool-result","toolCallId":"call-image","toolName":"inspect",
            "output":output
        }]}]))
        .unwrap(),
    );
    request.provider_options =
        serde_json::from_value(json!({"fixture":{"stream":stream}})).unwrap();
    request
}

fn content(parts: Value, stream: bool) -> ModelRequest {
    request(json!({"type":"content","value":parts}), stream)
}

async fn send(
    server: &MockServer,
    model: &dyn LanguageModel,
    request: ModelRequest,
    stream: bool,
) -> Result<Value, String> {
    server.reset().await;
    let response = if stream {
        ResponseTemplate::new(200).set_body_raw(
            concat!(
                "data: {\"id\":\"reply\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}\n\n",
                "data: [DONE]\n\n"
            ),
            "text/event-stream",
        )
    } else {
        ResponseTemplate::new(200).set_body_json(json!({
            "choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":1,"completion_tokens":1}
        }))
    };
    Mock::given(method("POST"))
        .respond_with(response)
        .mount(server)
        .await;
    model.generate(request).await.map_err(|e| e.to_string())?;
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].url.path(), "/chat/completions");
    Ok(serde_json::from_slice(&requests[0].body).unwrap())
}

fn resolved(server: &MockServer, setting: Option<Value>) -> adam_model::SharedModel {
    let authored = descriptor(server, setting);
    let restored = serde_json::from_slice(&serde_json::to_vec(&authored).unwrap()).unwrap();
    DefaultModelResolver::new(EnvCredentials::default())
        .resolve_instance(&restored)
        .unwrap()
}

fn assert_serialized(content: &Value, expected: &Value) {
    assert!(content.is_string(), "expected JSON text, got {content}");
    assert_eq!(
        serde_json::from_str::<Value>(content.as_str().unwrap()).unwrap(),
        *expected
    );
}

#[tokio::test]
async fn default_and_false_serialize_the_complete_ordered_native_content_array() {
    let server = MockServer::start().await;
    let parts = json!([
        {"type":"text","text":"image result","providerOptions":{"openaiCompatible":{"trace":"preserve"}}},
        file(inline(&[0, 1, 2, 3]), "image/png"),
        file(json!({"type":"reference","reference":{"fixture":"provider-id"}}), "application/zip"),
        {"type":"text","text":"last"}
    ]);
    for stream in [false, true] {
        for flag in [None, Some(false)] {
            let model = resolved(&server, flag.map(Value::Bool));
            let body = send(
                &server,
                model.as_ref(),
                content(parts.clone(), stream),
                stream,
            )
            .await
            .unwrap();
            assert_serialized(&body["messages"][0]["content"], &parts);
            assert!(body.get("supportsMultiPartToolContent").is_none());
        }
    }
}

#[tokio::test]
async fn text_only_content_is_json_while_plain_text_is_unchanged() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let model = resolved(&server, None);
        let parts = json!([{"type":"text","text":"first"},{"type":"text","text":"second"}]);
        let body = send(
            &server,
            model.as_ref(),
            content(parts.clone(), stream),
            stream,
        )
        .await
        .unwrap();
        assert_serialized(&body["messages"][0]["content"], &parts);
        let body = send(
            &server,
            model.as_ref(),
            request(json!({"type":"text","value":"plain"}), stream),
            stream,
        )
        .await
        .unwrap();
        assert_eq!(body["messages"][0]["content"], "plain");
    }
}

#[tokio::test]
async fn configured_true_preserves_order_and_inline_and_url_images_on_json_and_sse() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        assert_eq!(model.provider(), "fixture.chat");
        let body = send(
            &server,
            model.as_ref(),
            content(json!([
                {"type":"text","text":"before"},
                file(inline(&[0, 1, 2, 3]), "image/png"),
                file(json!({"type":"url","url":"https://example.invalid/image.webp"}), "image/webp"),
                {"type":"text","text":"after"}
            ]), stream),
            stream,
        )
        .await
        .unwrap();
        assert_eq!(
            body["messages"][0],
            json!({"role":"tool","tool_call_id":"call-image","content":[
                {"type":"text","text":"before"},
                {"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="}},
                {"type":"image_url","image_url":{"url":"https://example.invalid/image.webp"}},
                {"type":"text","text":"after"}
            ]})
        );
        assert_eq!(body["stream"], stream);
        assert!(body.get("supportsMultiPartToolContent").is_none());
    }
}

#[tokio::test]
async fn supported_media_and_raw_url_branches_follow_the_pinned_converter() {
    let server = MockServer::start().await;
    let encoded = inline(&[0, 1, 2, 3]);
    let mut named_pdf = file(encoded.clone(), "application/pdf");
    named_pdf["filename"] = json!("report.pdf");
    let cases = vec![
        (
            file(encoded.clone(), "image/jpg"),
            json!({"type":"image_url","image_url":{"url":"data:image/jpg;base64,AAECAw=="}}),
        ),
        (
            file(encoded.clone(), "image/png; charset=binary"),
            json!({"type":"image_url","image_url":{"url":"data:image/png; charset=binary;base64,AAECAw=="}}),
        ),
        (
            file(encoded.clone(), "video/mp4"),
            json!({"type":"video_url","video_url":{"url":"data:video/mp4;base64,AAECAw=="}}),
        ),
        (
            file(
                json!({"type":"url","url":"https://example.invalid/raw-image"}),
                "image",
            ),
            json!({"type":"image_url","image_url":{"url":"https://example.invalid/raw-image"}}),
        ),
        (
            file(
                json!({"type":"url","url":"https://example.invalid/video.webm"}),
                "video/*",
            ),
            json!({"type":"video_url","video_url":{"url":"https://example.invalid/video.webm"}}),
        ),
        (
            file(encoded.clone(), "audio/wav"),
            json!({"type":"input_audio","input_audio":{"data":"AAECAw==","format":"wav"}}),
        ),
        (
            file(encoded.clone(), "audio/mp3"),
            json!({"type":"input_audio","input_audio":{"data":"AAECAw==","format":"mp3"}}),
        ),
        (
            file(encoded.clone(), "audio/mpeg"),
            json!({"type":"input_audio","input_audio":{"data":"AAECAw==","format":"mp3"}}),
        ),
        (
            file(encoded, "application/pdf"),
            json!({"type":"file","file":{"filename":"document.pdf","file_data":"data:application/pdf;base64,AAECAw=="}}),
        ),
        (
            named_pdf,
            json!({"type":"file","file":{"filename":"report.pdf","file_data":"data:application/pdf;base64,AAECAw=="}}),
        ),
        (
            file(inline(b"plain\ntext"), "text/plain"),
            json!({"type":"text","text":"plain\ntext"}),
        ),
        (
            file(
                json!({"type":"url","url":"https://example.invalid/table.csv"}),
                "text/csv",
            ),
            json!({"type":"text","text":"https://example.invalid/table.csv"}),
        ),
        (
            file(inline(&[0xff, 0, b'a']), "text/plain"),
            json!({"type":"text","text":"\u{fffd}\0a"}),
        ),
        (
            file(inline(&[0xef, 0xbb, 0xbf, b'a']), "text/plain"),
            json!({"type":"text","text":"a"}),
        ),
    ];
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        for (part, expected) in &cases {
            let body = send(
                &server,
                model.as_ref(),
                content(json!([part]), stream),
                stream,
            )
            .await
            .unwrap();
            assert_eq!(body["messages"][0]["content"], json!([expected]), "{part}");
        }
    }
}

#[tokio::test]
async fn incomplete_inline_mime_uses_signatures_without_changing_complete_types() {
    let server = MockServer::start().await;
    let cases = [
        ("image", vec![0x89, b'P', b'N', b'G'], "image/png"),
        ("image/*", vec![0xff, 0xd8], "image/jpeg"),
        ("audio", vec![0xff, 0xfb], "audio/mpeg"),
        ("audio/*", b"RIFF\0\0\0\0WAVE".to_vec(), "audio/wav"),
        ("application/*", b"%PDF".to_vec(), "application/pdf"),
    ];
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        for (media, bytes, expected_type) in &cases {
            let body = send(
                &server,
                model.as_ref(),
                content(json!([file(inline(bytes), media)]), stream),
                stream,
            )
            .await
            .unwrap();
            let part = &body["messages"][0]["content"][0];
            if expected_type.starts_with("image/") {
                assert_eq!(
                    part["image_url"]["url"],
                    format!(
                        "data:{expected_type};base64,{}",
                        inline(bytes)["data"].as_str().unwrap()
                    )
                );
            } else if expected_type.starts_with("audio/") {
                assert_eq!(
                    part["input_audio"]["format"],
                    if *expected_type == "audio/wav" {
                        "wav"
                    } else {
                        "mp3"
                    }
                );
            } else {
                assert_eq!(
                    part["file"]["file_data"],
                    "data:application/pdf;base64,JVBERg=="
                );
            }
        }
    }
}

#[tokio::test]
async fn in_process_byte_payloads_use_the_same_lossless_inline_projection() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        let mut req = content(json!([file(inline(&[]), "image/png")]), stream);
        let ModelMessage::Tool { content, .. } = &mut req.messages[0] else {
            panic!("tool")
        };
        let ToolContentPart::ToolResult {
            output: ToolResultOutput::Content { value },
            ..
        } = &mut content[0]
        else {
            panic!("content")
        };
        let adam_protocol::ToolResultContentPart::File { data, .. } = &mut value[0] else {
            panic!("file")
        };
        *data = FileData::Tagged(TaggedFileData::Data {
            data: Box::new(FileData::Bytes(vec![0, 1, 2, 3])),
        });
        let body = send(&server, model.as_ref(), req, stream).await.unwrap();
        assert_eq!(
            body["messages"][0]["content"][0]["image_url"]["url"],
            "data:image/png;base64,AAECAw=="
        );
    }
}

#[tokio::test]
async fn unsupported_sources_and_media_fail_before_any_http_request() {
    let server = MockServer::start().await;
    let cases = [
        file(json!({"type":"url","url":"not a URL"}), "image/png"),
        file(
            json!({"type":"data","data":{"type":"url","url":"https://example.invalid/nested"}}),
            "image/png",
        ),
        file(
            json!({"type":"reference","reference":{"fixture":"id","deepseek":"other"}}),
            "image/png",
        ),
        file(json!({"type":"text","text":"plain"}), "text/plain"),
        file(
            json!({"type":"url","url":"https://example.invalid/audio.wav"}),
            "audio/wav",
        ),
        file(inline(&[0, 1]), "audio/ogg"),
        file(
            json!({"type":"url","url":"https://example.invalid/document.pdf"}),
            "application/pdf",
        ),
        file(inline(&[0, 1]), "application/zip"),
        file(inline(&[0, 1]), "model/custom"),
        file(inline(&[0, 1]), "image"),
        file(inline(&[0, 1]), "video/*"),
        file(inline(&[0, 1]), "audio/*"),
        file(inline(&[0, 1]), "application"),
    ];
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        for part in &cases {
            let result = send(
                &server,
                model.as_ref(),
                content(json!([part]), stream),
                stream,
            )
            .await;
            assert!(result.is_err(), "{part}");
            assert!(
                server.received_requests().await.unwrap().is_empty(),
                "{part}"
            );
        }
    }
}

#[tokio::test]
async fn own_namespace_metadata_preserves_precedence_and_ignores_other_namespaces() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        let parts = json!([
            {"type":"text","text":"original","providerOptions":{"openaiCompatible":{"text":"metadata wins","trace":"text"},"fixture":{"text":"wrong"}}},
            {"type":"file","mediaType":"image/png","data":inline(&[0, 1, 2, 3]),"providerOptions":{"openaiCompatible":{"image_url":{"url":"metadata://override"},"trace":"image"},"openai":{"image_url":{"url":"wrong"}}}},
            {"type":"text","text":"unchanged","providerOptions":{"fixture":{"text":"wrong"},"openai":{"text":"wrong"}}}
        ]);
        let body = send(&server, model.as_ref(), content(parts, stream), stream)
            .await
            .unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([
                {"type":"text","text":"metadata wins","trace":"text"},
                {"type":"image_url","image_url":{"url":"metadata://override"},"trace":"image"},
                {"type":"text","text":"unchanged"}
            ])
        );
        assert!(!body.to_string().contains("providerOptions"));
    }
}

#[tokio::test]
async fn tool_result_metadata_is_selected_at_its_own_level_after_content_projection() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        let mut req = content(json!([{"type":"text","text":"part"}]), stream);
        let ModelMessage::Tool {
            content,
            provider_options,
        } = &mut req.messages[0]
        else {
            panic!("tool")
        };
        *provider_options =
            serde_json::from_value(json!({"openaiCompatible":{"content":"message must not win"}}))
                .unwrap();
        let ToolContentPart::ToolResult {
            provider_options, ..
        } = &mut content[0]
        else {
            panic!("result")
        };
        *provider_options = serde_json::from_value(json!({"openaiCompatible":{"content":"result metadata wins","tool_call_id":"metadata-call"},"fixture":{"content":"wrong"}})).unwrap();
        let body = send(&server, model.as_ref(), req, stream).await.unwrap();
        assert_eq!(
            body["messages"][0],
            json!({"role":"tool","tool_call_id":"metadata-call","content":"result metadata wins"})
        );
    }
}

#[tokio::test]
async fn request_options_cannot_enable_a_factory_or_leak_the_capability_to_http() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for flag in [None, Some(false)] {
            let model = resolved(&server, flag.map(Value::Bool));
            let parts =
                json!([{"type":"text","text":"preserve"},file(inline(&[0, 1, 2, 3]), "image/png")]);
            let mut req = content(parts.clone(), stream);
            req.provider_options
                .as_mut()
                .unwrap()
                .get_mut("fixture")
                .unwrap()["supportsMultiPartToolContent"] = json!(true);
            let body = send(&server, model.as_ref(), req, stream).await.unwrap();
            assert_serialized(&body["messages"][0]["content"], &parts);
            assert!(body.get("supportsMultiPartToolContent").is_none());
        }
        let model = resolved(&server, Some(json!(true)));
        let mut req = content(
            json!([{"type":"text","text":"factory stays enabled"}]),
            stream,
        );
        req.provider_options
            .as_mut()
            .unwrap()
            .get_mut("fixture")
            .unwrap()["supportsMultiPartToolContent"] = json!(false);
        let body = send(&server, model.as_ref(), req, stream).await.unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([{"type":"text","text":"factory stays enabled"}])
        );
        assert!(body.get("supportsMultiPartToolContent").is_none());
    }
}

#[tokio::test]
async fn factory_namespace_and_boolean_validation_are_explicit() {
    let server = MockServer::start().await;
    let resolver = DefaultModelResolver::new(EnvCredentials::default());
    for invalid in [Value::Null, json!("true"), json!(1), json!([]), json!({})] {
        assert!(
            resolver
                .resolve_instance(&descriptor(&server, Some(invalid.clone())))
                .is_err(),
            "{invalid}"
        );
    }
    let mut wrong = descriptor(&server, None);
    wrong.provider_options = serde_json::from_value(json!({"openaiCompatible":{"supportsMultiPartToolContent":true},"openai":{"supportsMultiPartToolContent":true}})).unwrap();
    let model = resolver.resolve_instance(&wrong).unwrap();
    let parts = json!([{"type":"text","text":"still default"}]);
    let body = send(
        &server,
        model.as_ref(),
        content(parts.clone(), false),
        false,
    )
    .await
    .unwrap();
    assert_serialized(&body["messages"][0]["content"], &parts);
}

#[tokio::test]
async fn direct_compatible_construction_has_the_same_default_false_policy() {
    let server = MockServer::start().await;
    let model = OpenAiChatModel::new("image-model-name", "fixture")
        .with_base_url(server.uri())
        .with_provider("fixture.chat", "fixture");
    let parts = json!([{"type":"text","text":"first"},{"type":"text","text":"last"}]);
    let body = send(&server, &model, content(parts.clone(), false), false)
        .await
        .unwrap();
    assert_serialized(&body["messages"][0]["content"], &parts);
}

#[tokio::test]
async fn legacy_media_and_file_data_keep_history_tags_but_project_source_content() {
    let server = MockServer::start().await;
    let history = json!([
        {"type":"media","data":"AAECAw==","mediaType":"image/png","providerOptions":{"openaiCompatible":{"trace":"legacy-image"}}},
        {"type":"file-data","data":"JVBERg==","mediaType":"application/pdf","filename":"old.pdf","providerOptions":{"openaiCompatible":{"trace":"legacy-pdf"}}}
    ]);
    for stream in [false, true] {
        for enabled in [false, true] {
            let model = resolved(&server, Some(json!(enabled)));
            let req = content(history.clone(), stream);
            let persisted = serde_json::to_value(&req.messages).unwrap();
            assert_eq!(persisted[0]["content"][0]["output"]["value"], history);
            let body = send(&server, model.as_ref(), req, stream).await.unwrap();
            let expected = if enabled {
                json!([
                    {"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="},"trace":"legacy-image"},
                    {"type":"file","file":{"filename":"old.pdf","file_data":"data:application/pdf;base64,JVBERg=="},"trace":"legacy-pdf"}
                ])
            } else {
                json!([
                    {"type":"file","data":{"type":"data","data":"AAECAw=="},"mediaType":"image/png","providerOptions":{"openaiCompatible":{"trace":"legacy-image"}}},
                    {"type":"file","data":{"type":"data","data":"JVBERg=="},"mediaType":"application/pdf","filename":"old.pdf","providerOptions":{"openaiCompatible":{"trace":"legacy-pdf"}}}
                ])
            };
            if enabled {
                assert_eq!(body["messages"][0]["content"], expected);
            } else {
                assert_serialized(&body["messages"][0]["content"], &expected);
            }
        }
    }
}

#[tokio::test]
async fn native_openai_keeps_text_error_formatting_and_tagged_file_fences() {
    let server = MockServer::start().await;
    let native = OpenAiChatModel::new("gpt-fixture", "fixture").with_base_url(server.uri());
    for (output, expected) in [
        (
            json!({"type":"content","value":[{"type":"text","text":"first"},{"type":"text","text":"last"}]}),
            json!("first\nlast"),
        ),
        (
            json!({"type":"error-text","value":"failed"}),
            json!("{\"error\":\"failed\"}"),
        ),
        (
            json!({"type":"execution-denied"}),
            json!("Tool execution denied"),
        ),
    ] {
        let mut req = request(output, false);
        req.provider_options = serde_json::from_value(
            json!({"openai":{"stream":false,"supportsMultiPartToolContent":true}}),
        )
        .unwrap();
        let body = send(&server, &native, req, false).await.unwrap();
        assert_eq!(body["messages"][0]["content"], expected);
    }
    for model in [
        Box::new(native) as Box<dyn LanguageModel>,
        Box::new(OpenAiResponsesModel::new("gpt-fixture", "fixture").with_base_url(server.uri())),
    ] {
        let req = content(json!([file(inline(&[0, 1]), "image/png")]), false);
        assert!(send(&server, model.as_ref(), req, false).await.is_err());
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[test]
fn custom_tool_content_remains_an_explicit_protocol_boundary_error() {
    assert!(
        serde_json::from_value::<Vec<ModelMessage>>(json!([{"role":"tool","content":[{
            "type":"tool-result","toolCallId":"call","toolName":"inspect",
            "output":{"type":"content","value":[{"type":"custom","kind":"opaque","payload":{}}]}
        }]}]))
        .is_err()
    );
}

#[tokio::test]
async fn direct_typed_factory_builder_enables_only_compatible_chat() {
    let server = MockServer::start().await;
    let model = OpenAiChatModel::new("fixture", "fixture")
        .with_provider("fixture.chat", "fixture")
        .with_compatible_tool_content(true)
        .with_base_url(server.uri());
    let body = send(
        &server,
        &model,
        content(json!([file(inline(&[1]), "image/png")]), false),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        body["messages"][0]["content"][0]["image_url"]["url"],
        "data:image/png;base64,AQ=="
    );
    let native = OpenAiChatModel::new("gpt-fixture", "fixture").with_compatible_tool_content(true);
    assert!(
        native
            .build_body(&content(json!([file(inline(&[1]), "image/png")]), false))
            .is_err()
    );
    for api in [ModelApi::Responses, ModelApi::Completions] {
        let mut instance = descriptor(&server, Some(json!(true)));
        instance.api = Some(api);
        assert!(
            DefaultModelResolver::new(EnvCredentials::default())
                .resolve_instance(&instance)
                .is_err()
        );
    }
}

#[tokio::test]
async fn source_atob_forgiving_inputs_and_invalid_padding_are_projected_before_http() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let model = resolved(&server, Some(json!(true)));
        for encoded in ["AA", "AA==", "AB==", " A A==\n", "AA\u{c}=="] {
            let body = send(
                &server,
                model.as_ref(),
                content(
                    json!([file(json!({"type":"data","data":encoded}), "text/plain")]),
                    stream,
                ),
                stream,
            )
            .await
            .unwrap();
            assert_eq!(
                body["messages"][0]["content"],
                json!([{"type":"text","text":"\0"}])
            );
        }
        for encoded in ["AA=", "AAA==", "A", "A===", "AA\u{b}==", "@@=="] {
            let result = send(
                &server,
                model.as_ref(),
                content(
                    json!([file(json!({"type":"data","data":encoded}), "text/plain")]),
                    stream,
                ),
                stream,
            )
            .await;
            assert!(result.is_err(), "{encoded}");
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn public_native_file_representations_and_shared_user_projection_keep_payload_meaning() {
    let server = MockServer::start().await;
    let model = resolved(&server, Some(json!(true)));
    for (data, expected) in [
        (
            FileData::Bytes(vec![0, 1, 2, 3]),
            "data:image/png;base64,AAECAw==",
        ),
        (
            FileData::Text("AAECAw==".into()),
            "data:image/png;base64,AAECAw==",
        ),
        (
            FileData::Text("data:image/png;base64,AAECAw==".into()),
            "data:image/png;base64,AAECAw==",
        ),
        (
            FileData::Url("https://example.invalid/image.png".parse().unwrap()),
            "https://example.invalid/image.png",
        ),
        (
            FileData::Text("https://example.invalid/image.png".into()),
            "https://example.invalid/image.png",
        ),
        // Explicit inline strings are never reinterpreted as remote URLs.
        (
            FileData::Tagged(TaggedFileData::Data {
                data: Box::new(FileData::Text("https://not-a-fetch".into())),
            }),
            "data:image/png;base64,https://not-a-fetch",
        ),
    ] {
        let mut req = content(json!([file(inline(&[]), "image/png")]), false);
        let ModelMessage::Tool { content, .. } = &mut req.messages[0] else {
            panic!("tool")
        };
        let ToolContentPart::ToolResult {
            output: ToolResultOutput::Content { value },
            ..
        } = &mut content[0]
        else {
            panic!("content")
        };
        let adam_protocol::ToolResultContentPart::File { data: stored, .. } = &mut value[0] else {
            panic!("file")
        };
        *stored = data;
        let body = send(&server, model.as_ref(), req, false).await.unwrap();
        assert_eq!(
            body["messages"][0]["content"][0]["image_url"]["url"],
            expected
        );
    }
    let mut req = ModelRequest::new(serde_json::from_value(json!([{"role":"user","content":[
        {"type":"text","text":"describe","providerOptions":{"openaiCompatible":{"trace":"user"}}},
        {"type":"file","data":inline(&[0,1,2,3]),"mediaType":"video/mp4"},
        {"type":"image","image":inline(&[0,1,2,3])}
    ]}])).unwrap());
    req.provider_options = serde_json::from_value(json!({"fixture":{"stream":false}})).unwrap();
    let body = send(&server, model.as_ref(), req, false).await.unwrap();
    assert_eq!(
        body["messages"][0]["content"],
        json!([
            {"type":"text","text":"describe","trace":"user"},
            {"type":"video_url","video_url":{"url":"data:video/mp4;base64,AAECAw=="}},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="}}
        ])
    );
}

#[tokio::test]
async fn configured_ollama_retains_default_policy_and_uses_its_own_namespace() {
    let server = MockServer::start().await;
    let parts = json!([file(inline(&[0]), "image/png")]);
    for enabled in [false, true] {
        let mut authored = descriptor(&server, None);
        authored.provider = "ollama".into();
        authored.provider_options =
            serde_json::from_value(json!({"ollama":{"supportsMultiPartToolContent":enabled}}))
                .unwrap();
        let model = DefaultModelResolver::new(EnvCredentials::default())
            .resolve_instance(&authored)
            .unwrap();
        let mut req = content(parts.clone(), false);
        req.provider_options = serde_json::from_value(json!({"ollama":{"stream":false}})).unwrap();
        let body = send(&server, model.as_ref(), req, false).await.unwrap();
        assert_eq!(model.provider(), "ollama.chat");
        if enabled {
            assert_eq!(
                body["messages"][0]["content"],
                json!([{"type":"image_url","image_url":{"url":"data:image/png;base64,AA=="}}])
            );
        } else {
            assert_serialized(&body["messages"][0]["content"], &parts);
        }
        assert!(body.get("supportsMultiPartToolContent").is_none());
    }
}
