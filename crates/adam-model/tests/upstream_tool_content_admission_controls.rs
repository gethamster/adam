//! Meaningful inherited-branch controls for the bounded multipart cohort.
//! Resolver cases construct clients with static fake credentials only; the sole
//! generate call targets this file's local wiremock server.
use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::providers::{AnthropicModel, MistralChatModel, OpenAiChatModel, convert};
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_model::{LanguageModel, ModelRequest, SharedModel, ToolSpec};
use adam_protocol::ToolResultOutput;
use base64::Engine;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn tool_request(parts: Value) -> ModelRequest {
    ModelRequest::new(serde_json::from_value(json!([{
        "role":"tool","content":[{"type":"tool-result","toolCallId":"legacy-call","toolName":"capture",
            "output":{"type":"content","value":parts}}]
    }])).unwrap())
}

#[test]
fn legacy_text_projection_preserves_every_output_branch_and_old_content_variant() {
    for (wire, expected) in [
        (json!({"type":"text","value":"plain"}), "plain"),
        (json!({"type":"error-text","value":"failure"}), "failure"),
        (json!({"type":"json","value":{"count":2}}), "{\"count\":2}"),
        (
            json!({"type":"error-json","value":{"failed":true}}),
            "{\"failed\":true}",
        ),
        (
            json!({"type":"execution-denied","reason":"policy"}),
            "policy",
        ),
        (json!({"type":"execution-denied"}), "Tool execution denied"),
        (
            json!({"type":"content","value":[
                {"type":"text","text":"captured","providerOptions":{"openaiCompatible":{"text":"must not override legacy text"}}},
                {"type":"media","data":"AAECAw==","mediaType":"image/png"},
                {"type":"file-data","data":"JVBERg==","mediaType":"application/pdf","filename":"old.pdf"},
                {"type":"file","data":{"type":"reference","reference":{"fixture":"opaque-id"}},"mediaType":"text/plain"}
            ]}),
            "captured\n[image/png attachment]\n[application/pdf attachment]\n[text/plain attachment]",
        ),
    ] {
        let output: ToolResultOutput = serde_json::from_value(wire).unwrap();
        assert_eq!(convert::tool_result_text(&output), expected);
    }
}

#[test]
fn native_anthropic_text_media_and_file_data_keep_their_exact_existing_projection() {
    let request = tool_request(json!([
        {"type":"text","text":"captured","providerOptions":{"openaiCompatible":{"text":"wrong"}}},
        {"type":"media","data":"AAECAw==","mediaType":"image/png","providerOptions":{"deepseek":{"imageDetail":"low"}}},
        {"type":"file-data","data":"AQID","mediaType":"image/jpeg","filename":"old.jpg"}
    ]));
    let body = AnthropicModel::new("claude-fixture", "static-fake-anthropic")
        .build_body(&request)
        .unwrap();
    assert_eq!(
        body["messages"],
        json!([{"role":"user","content":[{
            "type":"tool_result","tool_use_id":"legacy-call","content":[
                {"type":"text","text":"captured"},
                {"type":"image","source":{"type":"base64","media_type":"image/png","data":"AAECAw=="}},
                {"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":"AQID"}}
            ]
        }]}])
    );
}

#[test]
fn native_chat_projects_openai_provider_tool_arguments_and_filters_foreign_ids() {
    let model = OpenAiChatModel::new("gpt-fixture", "static-fake-openai");
    let hosted = ToolSpec::Provider {
        name: "search-alias".into(),
        id: "openai.web_search".into(),
        args: json!({"search_context_size":"low","user_location":{"type":"approximate","country":"US"}}).as_object().unwrap().clone(),
        provider_options: None,
    };
    let foreign = ToolSpec::Provider {
        name: "foreign-alias".into(),
        id: "other.search".into(),
        args: json!({"private":"not-forwarded"})
            .as_object()
            .unwrap()
            .clone(),
        provider_options: None,
    };
    let body = model
        .build_body(&ModelRequest {
            tools: vec![foreign.clone(), hosted],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        body["tools"],
        json!([{
            "type":"web_search","search_context_size":"low",
            "user_location":{"type":"approximate","country":"US"}
        }])
    );
    let filtered = model
        .build_body(&ModelRequest {
            tools: vec![foreign],
            ..Default::default()
        })
        .unwrap();
    assert!(filtered.get("tools").is_none());
}

#[tokio::test]
async fn compatible_text_base64url_decodes_lossily_on_the_actual_local_http_request() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":1,"completion_tokens":1}
        })))
        .mount(&server)
        .await;
    let model = OpenAiChatModel::new("fixture-model", "static-fake-compatible")
        .with_base_url(server.uri())
        .with_provider("fixture.chat", "fixture")
        .with_compatible_tool_content(true);
    let mut request = tool_request(json!([{
        "type":"file","mediaType":"text/plain","data":{"type":"data","data":"--__"}
    }]));
    request.provider_options = serde_json::from_value(json!({"fixture":{"stream":false}})).unwrap();
    model.generate(request).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        body["messages"][0]["content"],
        json!([{"type":"text","text":"���"}])
    );
    assert!(body.get("supportsMultiPartToolContent").is_none());
}

#[test]
fn mistral_native_detector_skips_a_bounded_id3_header_before_image_and_pdf_signatures() {
    let model = MistralChatModel::new("mistral-fixture", "static-fake-mistral");
    for (signature, media, resolved, field) in [
        (b"\x89PNG".as_slice(), "image/*", "image/png", "image_url"),
        (
            b"%PDF".as_slice(),
            "application",
            "application/pdf",
            "document_url",
        ),
    ] {
        // The existing source fixture's synchsafe length is one byte; X is its tag data.
        let mut bytes = b"ID3\x04\0\0\0\0\0\x01X".to_vec();
        bytes.extend_from_slice(signature);
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        let request = ModelRequest::new(serde_json::from_value(json!([{
            "role":"user","content":[{"type":"file","mediaType":media,"data":{"type":"data","data":encoded}}]
        }])).unwrap());
        let body = model.build_body(&request).unwrap();
        assert_eq!(
            body["messages"][0]["content"][0],
            json!({
                "type":field,(field):format!("data:{resolved};base64,{encoded}")
            })
        );
    }
    let request = ModelRequest::new(serde_json::from_value(json!([{
        "role":"user","content":[{"type":"file","mediaType":"image", "data":{"type":"data","data":base64::engine::general_purpose::STANDARD.encode(b"ID3\x04\0\0\0\0\x01\0X\x89PNG")}}]
    }])).unwrap());
    assert!(
        model.build_body(&request).is_err(),
        "declared tag exceeds available bytes"
    );
}

fn instance(provider: &str) -> ModelInstance {
    ModelInstance {
        provider: provider.into(),
        model_id: "constructor-only-fixture".into(),
        base_url: None,
        api_key_env: None,
        api: None,
        provider_options: None,
    }
}

fn credentials(extra: &[(&str, &str)]) -> EnvCredentials {
    EnvCredentials {
        extra: extra
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect(),
        ..Default::default()
    }
}

fn construct(credentials: EnvCredentials, instance: &ModelInstance, provider: &str) -> SharedModel {
    let model = DefaultModelResolver::new(credentials)
        .resolve_instance(instance)
        .unwrap();
    assert_eq!(model.provider(), provider);
    assert_eq!(model.model_id(), "constructor-only-fixture");
    model
}

#[test]
fn native_google_constructor_uses_explicit_default_and_fallback_keys_without_external_io() {
    for base in [None, Some("https://constructor.invalid/google")] {
        let configured = ModelInstance {
            base_url: base.map(str::to_owned),
            api: Some(ModelApi::Gemini),
            ..instance("google")
        };
        construct(
            credentials(&[("GOOGLE_GENERATIVE_AI_API_KEY", "static-google")]),
            &configured,
            "google.generative-ai",
        );
        construct(
            credentials(&[("GOOGLE_API_KEY", "static-fallback")]),
            &configured,
            "google.generative-ai",
        );
        let explicit = ModelInstance {
            api_key_env: Some("SELECTED_GOOGLE".into()),
            ..configured.clone()
        };
        construct(
            credentials(&[("SELECTED_GOOGLE", "static-selected")]),
            &explicit,
            "google.generative-ai",
        );
        let error = DefaultModelResolver::new(credentials(&[(
            "GOOGLE_API_KEY",
            "ambient-must-not-fallback",
        )]))
        .resolve_instance(&explicit)
        .err()
        .expect("missing selected key");
        assert!(error.to_string().contains("SELECTED_GOOGLE"));
        assert!(
            DefaultModelResolver::new(credentials(&[]))
                .resolve_instance(&configured)
                .is_err()
        );
    }
}

#[test]
fn native_anthropic_and_openai_constructor_overrides_never_resolve_or_send_credentials() {
    for base in [None, Some("https://constructor.invalid/provider")] {
        let anthropic = ModelInstance {
            base_url: base.map(str::to_owned),
            ..instance("anthropic")
        };
        construct(
            EnvCredentials {
                anthropic_api_key: Some("static-anthropic".into()),
                ..Default::default()
            },
            &anthropic,
            "anthropic.messages",
        );
        assert!(
            DefaultModelResolver::new(credentials(&[]))
                .resolve_instance(&anthropic)
                .is_err()
        );
        for (api, provider) in [
            (None, "openai.responses"),
            (Some(ModelApi::Responses), "openai.responses"),
            (Some(ModelApi::ChatCompletions), "openai.chat"),
        ] {
            let openai = ModelInstance {
                api,
                base_url: base.map(str::to_owned),
                ..instance("openai")
            };
            construct(
                EnvCredentials {
                    openai_api_key: Some("static-openai".into()),
                    ..Default::default()
                },
                &openai,
                provider,
            );
            assert!(
                DefaultModelResolver::new(credentials(&[]))
                    .resolve_instance(&openai)
                    .is_err()
            );
        }
    }
}

#[test]
fn gateway_constructor_selects_explicit_or_default_base_and_local_gate_without_requesting_auth() {
    for base in [None, Some("https://constructor.invalid/explicit")] {
        let gateway = ModelInstance {
            base_url: base.map(str::to_owned),
            ..instance("gateway")
        };
        construct(
            EnvCredentials {
                gateway_api_key: Some("static-gateway".into()),
                gateway_base_url: Some("https://constructor.invalid/default".into()),
                ..Default::default()
            },
            &gateway,
            "gateway",
        );
        assert!(
            DefaultModelResolver::new(credentials(&[]))
                .resolve_instance(&gateway)
                .is_err()
        );
        construct(
            EnvCredentials {
                local_gateway: true,
                ..Default::default()
            },
            &gateway,
            "gateway",
        );
    }
}

#[test]
fn ollama_unknown_registry_and_authored_mock_construction_are_explicit_and_offline() {
    construct(credentials(&[]), &instance("ollama"), "ollama.chat");
    let error = DefaultModelResolver::new(credentials(&[]))
        .resolve_instance(&instance("unknown-no-base-fixture"))
        .err()
        .expect("base is mandatory");
    assert!(error.to_string().contains("needs a base URL"));
    let missing = ModelInstance {
        model_id: "unregistered-multipart-fixture-9a11f".into(),
        ..instance("eve-mock")
    };
    for mock_authored_models in [false, true] {
        let error = DefaultModelResolver::new(EnvCredentials {
            mock_authored_models,
            ..Default::default()
        })
        .resolve_instance(&missing)
        .err()
        .expect("registry lookup is not bypassed");
        assert!(error.to_string().contains("No mock model named"));
    }
    let resolver = DefaultModelResolver::new(EnvCredentials {
        mock_authored_models: true,
        ..Default::default()
    });
    let authored = resolver
        .resolve_instance(&instance("unknown-no-base-fixture"))
        .unwrap();
    assert!(authored.is_mock());
    assert_eq!(authored.provider(), "eve-runtime-mock");
    assert_eq!(
        authored.model_id(),
        "unknown-no-base-fixture/constructor-only-fixture"
    );
    let bare = resolver
        .resolve_gateway_id("openai/constructor-only-fixture")
        .unwrap();
    assert!(bare.is_mock());
    assert_eq!(bare.provider(), "eve-runtime-mock");
    assert_eq!(bare.model_id(), "openai/constructor-only-fixture");
}
