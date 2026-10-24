//! AI #22466: preuploaded references use configured provider ownership, never uploads.
//! Source: 2c6996ec621b677e902038b1b834d8ffaa0b307d (JSON/SSE local HTTP).
use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::providers::OpenAiChatModel;
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_model::{LanguageModel, ModelRequest};
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const PROVIDER: &str = "test-provider";
const OPTIONS: &str = "testProvider";

fn reference_part(reference: Value, media: &str) -> Value {
    json!({"type":"file", "mediaType":media, "filename":"document.pdf",
        "data":{"type":"reference", "reference":reference}})
}

fn user(part: Value) -> Value {
    json!([{"role":"user", "content":[part]}])
}

fn tool(parts: Value) -> Value {
    json!([{"role":"tool", "content":[{"type":"tool-result", "toolCallId":"call-ref",
        "toolName":"read_file", "output":{"type":"content", "value":parts}}]}])
}

fn request(messages: Value, namespace: &str, stream: bool) -> ModelRequest {
    let mut request = ModelRequest::new(serde_json::from_value(messages).unwrap());
    request.provider_options =
        serde_json::from_value(json!({namespace:{"stream":stream}})).unwrap();
    request
}

fn direct(server: &MockServer, enabled: bool) -> OpenAiChatModel {
    OpenAiChatModel::new("reference-fixture", "synthetic-test-key")
        .with_base_url(server.uri())
        .with_provider("test-provider.chat", OPTIONS)
        .with_compatible_tool_content(enabled)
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
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            ),
            "text/event-stream",
        )
    } else {
        ResponseTemplate::new(200).set_body_json(json!({
            "choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]
        }))
    };
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(response)
        .mount(server)
        .await;
    model
        .generate(request)
        .await
        .map_err(|error| error.to_string())?;
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    Ok(serde_json::from_slice(&calls[0].body).unwrap())
}

#[tokio::test]
async fn configured_provider_wins_over_camelcase_options_for_json_and_sse_user_files() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for media in ["application/pdf", "image/png"] {
            for enabled in [false, true] {
                let mut part = reference_part(
                    json!({PROVIDER:"file-configured", OPTIONS:"file-wrong-options", "openai":"file-wrong-openai"}),
                    media,
                );
                part["providerOptions"] = json!({
                    "openaiCompatible":{"customOption":"preserved"},
                    OPTIONS:{"customOption":"wrong-namespace"}
                });
                let body = send(
                    &server,
                    &direct(&server, enabled),
                    request(user(part), OPTIONS, stream),
                    stream,
                )
                .await
                .unwrap();
                assert_eq!(
                    body["messages"][0]["content"],
                    json!([
                        {"type":"file","file":{"file_id":"file-configured"},"customOption":"preserved"}
                    ])
                );
                assert!(body.get("supportsMultiPartToolContent").is_none());
            }
        }
    }
}

#[tokio::test]
async fn restored_resolver_configuration_keeps_hyphenated_reference_ownership() {
    let server = MockServer::start().await;
    let instance = ModelInstance {
        provider: PROVIDER.into(),
        model_id: "reference-fixture".into(),
        base_url: Some(server.uri()),
        api_key_env: None,
        api: Some(ModelApi::ChatCompletions),
        provider_options: None,
    };
    let restored = serde_json::from_slice(&serde_json::to_vec(&instance).unwrap()).unwrap();
    let model = DefaultModelResolver::new(EnvCredentials::default())
        .resolve_instance(&restored)
        .unwrap();
    assert_eq!(model.provider(), "test-provider.chat");
    for stream in [false, true] {
        let part = reference_part(
            json!({PROVIDER:"file-restored",OPTIONS:"wrong"}),
            "application/pdf",
        );
        let body = send(
            &server,
            model.as_ref(),
            request(user(part), PROVIDER, stream),
            stream,
        )
        .await
        .unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([{"type":"file","file":{"file_id":"file-restored"}}])
        );
    }
}

#[tokio::test]
async fn reference_resolution_precedes_inline_media_validation() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for media in ["model/custom", "image/*", "audio/ogg", "application/zip"] {
            let part = reference_part(json!({PROVIDER:"file-opaque"}), media);
            let body = send(
                &server,
                &direct(&server, false),
                request(user(part), OPTIONS, stream),
                stream,
            )
            .await
            .unwrap();
            assert_eq!(
                body["messages"][0]["content"],
                json!([{"type":"file","file":{"file_id":"file-opaque"}}])
            );
        }
    }
}

#[tokio::test]
async fn opted_in_tool_result_preserves_text_reference_and_inline_image_order() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let parts = json!([
            {"type":"text","text":"before"},
            reference_part(json!({PROVIDER:"file-tool",OPTIONS:"wrong"}), "application/pdf"),
            {"type":"file","mediaType":"image/png","data":{"type":"data","data":"AAECAw=="}}
        ]);
        let body = send(
            &server,
            &direct(&server, true),
            request(tool(parts), OPTIONS, stream),
            stream,
        )
        .await
        .unwrap();
        assert_eq!(
            body["messages"][0],
            json!({"role":"tool","tool_call_id":"call-ref","content":[
                {"type":"text","text":"before"},
                {"type":"file","file":{"file_id":"file-tool"}},
                {"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="}}
            ]})
        );
    }
}

#[tokio::test]
async fn default_off_tool_content_keeps_references_as_json_and_request_cannot_enable_it() {
    let server = MockServer::start().await;
    let mut part = reference_part(
        json!({PROVIDER:"file-tool",OPTIONS:"other"}),
        "application/pdf",
    );
    part["providerOptions"] = json!({"openaiCompatible":{"trace":"preserved"}});
    let parts = json!([{"type":"text","text":"before"},part]);
    for stream in [false, true] {
        let mut input = request(tool(parts.clone()), OPTIONS, stream);
        input
            .provider_options
            .as_mut()
            .unwrap()
            .get_mut(OPTIONS)
            .unwrap()["supportsMultiPartToolContent"] = json!(true);
        let body = send(&server, &direct(&server, false), input, stream)
            .await
            .unwrap();
        let encoded = body["messages"][0]["content"]
            .as_str()
            .expect("default tool content is JSON text");
        assert_eq!(serde_json::from_str::<Value>(encoded).unwrap(), parts);
        assert!(body.get("supportsMultiPartToolContent").is_none());
    }
}

#[tokio::test]
async fn openai_compatible_metadata_still_overrides_projected_reference_fields_last() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for is_tool in [false, true] {
            let mut part = reference_part(json!({PROVIDER:"file-source"}), "application/pdf");
            part["providerOptions"] = json!({
                "openaiCompatible":{"file":{"file_id":"metadata-wins"},"trace":"preserved"},
                OPTIONS:{"file":{"file_id":"wrong-namespace"}}
            });
            let messages = if is_tool {
                tool(json!([part]))
            } else {
                user(part)
            };
            let body = send(
                &server,
                &direct(&server, true),
                request(messages, OPTIONS, stream),
                stream,
            )
            .await
            .unwrap();
            assert_eq!(
                body["messages"][0]["content"],
                json!([
                    {"type":"file","file":{"file_id":"metadata-wins"},"trace":"preserved"}
                ])
            );
        }
    }
}

#[tokio::test]
async fn missing_or_invalid_own_reference_fails_before_http_without_echoing_private_ids() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for reference in [
            json!({OPTIONS:"private-other-id","openai":"private-other-id"}),
            json!({PROVIDER:null,"openai":"private-other-id"}),
            json!({PROVIDER:42}),
            json!({PROVIDER:""}),
            json!(""),
            json!(null),
            json!(["private-other-id"]),
        ] {
            for is_tool in [false, true] {
                let mut part = reference_part(reference.clone(), "application/pdf");
                part["providerOptions"] = json!({"openaiCompatible":{"file":{"file_id":"metadata-cannot-rescue-missing-key"}}});
                let messages = if is_tool {
                    tool(json!([part]))
                } else {
                    user(part)
                };
                let result = send(
                    &server,
                    &direct(&server, true),
                    request(messages, OPTIONS, stream),
                    stream,
                )
                .await;
                let error = result.expect_err("reference admission must fail");
                assert!(!error.contains("private-other-id"));
                assert!(!error.contains("metadata-cannot-rescue-missing-key"));
                assert!(server.received_requests().await.unwrap().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn legacy_direct_string_reference_is_an_explicit_native_compatibility_adaptation() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for is_tool in [false, true] {
            let part = reference_part(json!("legacy-file-id"), "application/pdf");
            let messages = if is_tool {
                tool(json!([part]))
            } else {
                user(part)
            };
            let body = send(
                &server,
                &direct(&server, true),
                request(messages, OPTIONS, stream),
                stream,
            )
            .await
            .unwrap();
            assert_eq!(
                body["messages"][0]["content"],
                json!([{"type":"file","file":{"file_id":"legacy-file-id"}}])
            );
        }
    }
}
