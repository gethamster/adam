//! Pinned Responses user-file conversion, including Azure's separate reference identity.
use adam_model::providers::{
    AzureAuthentication, AzureOpenAiProvider, AzureProviderSettings, OpenAiResponsesModel,
};
use adam_model::{LanguageModel, ModelRequest};
use adam_protocol::{FileData, ModelMessage, UserContentPart, UserMessageContent};
use base64::Engine;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn file(data: Value, media: &str) -> Value {
    json!({"type":"file","data":data,"mediaType":media})
}
fn request(parts: Value, azure: bool, options: Value) -> ModelRequest {
    let mut request = ModelRequest::new(
        serde_json::from_value(json!([{"role":"user","content":parts}])).unwrap(),
    );
    request.provider_options =
        serde_json::from_value(json!({(if azure {"azure"} else {"openai"}):options})).unwrap();
    request
}
async fn send(
    server: &MockServer,
    azure: bool,
    stream: bool,
    mut request: ModelRequest,
) -> Result<Value, String> {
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
    request
        .provider_options
        .as_mut()
        .unwrap()
        .get_mut(if azure { "azure" } else { "openai" })
        .unwrap()["stream"] = json!(stream);
    if azure {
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
        .generate(request)
        .await
    } else {
        OpenAiResponsesModel::new("gpt-5.4", "fixture")
            .with_base_url(server.uri())
            .generate(request)
            .await
    }
    .map_err(|error| error.to_string())?;
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    Ok(serde_json::from_slice(&calls[0].body).unwrap())
}

#[tokio::test]
async fn unsupported_inline_mime_requires_true_and_consumes_the_control() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            for flag in [None, Some(false), Some(true)] {
                let mut options = json!({});
                if let Some(flag) = flag {
                    options["passThroughUnsupportedFiles"] = json!(flag);
                }
                let result = send(
                    &server,
                    azure,
                    stream,
                    request(json!([file(json!("Y29sCg=="), "text/csv")]), azure, options),
                )
                .await;
                if flag == Some(true) {
                    let body = result.unwrap();
                    assert_eq!(
                        body["input"][0]["content"][0],
                        json!({"type":"input_file","filename":"part-0","file_data":"data:text/csv;base64,Y29sCg=="})
                    );
                    assert!(body.get("passThroughUnsupportedFiles").is_none());
                } else {
                    assert!(result.is_err(), "{azure} {stream} {flag:?}");
                    assert!(server.received_requests().await.unwrap().is_empty());
                }
            }
        }
    }
}

#[tokio::test]
async fn invalid_optional_file_controls_fail_even_with_no_attachments() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for value in [Value::Null, json!("true"), json!(0), json!([]), json!({})] {
            let result = send(
                &server,
                azure,
                false,
                request(
                    json!([]),
                    azure,
                    json!({"passThroughUnsupportedFiles":value}),
                ),
            )
            .await;
            assert!(result.is_err(), "{azure} {value}");
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn file_url_and_inline_pdf_have_distinct_wire_shapes_and_indexed_names() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            let mut named = file(json!("JVBERg=="), "application/pdf");
            named["filename"] = json!("report.pdf");
            let parts = json!([{"type":"text","text":"Read"},file(json!("JVBERg=="),"application/pdf"),named,file(json!({"type":"url","url":"https://example.invalid/table.csv"}),"text/csv")]);
            let body = send(&server, azure, stream, request(parts, azure, json!({})))
                .await
                .unwrap();
            assert_eq!(
                body["input"][0]["content"][1],
                json!({"type":"input_file","filename":"part-1.pdf","file_data":"data:application/pdf;base64,JVBERg=="})
            );
            assert_eq!(body["input"][0]["content"][2]["filename"], "report.pdf");
            assert_eq!(
                body["input"][0]["content"][3],
                json!({"type":"input_file","file_url":"https://example.invalid/table.csv"})
            );
        }
    }
}

#[tokio::test]
async fn image_file_parts_and_legacy_image_parts_share_selected_metadata() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            let options = json!({"openai":{"imageDetail":"low","promptCacheBreakpoint":{"mode":"explicit"}},"azure":{"imageDetail":"high","promptCacheBreakpoint":{"mode":"explicit"}}});
            let mut image = file(json!("iVBORw=="), "image/png");
            image["providerOptions"] = options.clone();
            let legacy = json!({"type":"image","image":{"type":"url","url":"https://example.invalid/image.png"},"providerOptions":options});
            let text = json!({"type":"text","text":"Look","providerOptions":{"openai":{"promptCacheBreakpoint":{"mode":"explicit"}},"azure":{"promptCacheBreakpoint":{"mode":"explicit"}}}});
            let body = send(
                &server,
                azure,
                stream,
                request(json!([image, legacy, text]), azure, json!({})),
            )
            .await
            .unwrap();
            let content = &body["input"][0]["content"];
            assert_eq!(
                content[0],
                json!({"type":"input_image","image_url":"data:image/png;base64,iVBORw==","detail":if azure {"high"}else{"low"},"prompt_cache_breakpoint":{"mode":"explicit"}})
            );
            assert_eq!(content[1]["type"], "input_image");
            assert_eq!(content[1]["detail"], if azure { "high" } else { "low" });
            assert_eq!(
                content[2],
                json!({"type":"input_text","text":"Look","prompt_cache_breakpoint":{"mode":"explicit"}})
            );
        }
    }
}

#[tokio::test]
async fn provider_reference_identity_is_explicit_and_survives_serialized_replay() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for stream in [false, true] {
            let reference = json!({"type":"reference","reference":{"openai":"file-openai","azure":"assistant-azure"}});
            let request = request(
                json!([
                    file(reference.clone(), "image/png"),
                    file(reference, "text/csv")
                ]),
                azure,
                json!({}),
            );
            let saved = serde_json::to_value(&request.messages).unwrap();
            let body = send(&server, azure, stream, request.clone()).await.unwrap();
            let id = if azure {
                "assistant-azure"
            } else {
                "file-openai"
            };
            assert_eq!(
                body["input"][0]["content"],
                json!([{"type":"input_image","file_id":id},{"type":"input_file","file_id":id}])
            );
            assert!(!body.to_string().contains("reference"));
            let mut replay = request;
            replay.messages = serde_json::from_value(saved.clone()).unwrap();
            let replay = send(&server, azure, stream, replay).await.unwrap();
            assert_eq!(replay["input"], body["input"]);
            assert_eq!(
                serde_json::to_value(
                    serde_json::from_value::<Vec<ModelMessage>>(saved.clone()).unwrap()
                )
                .unwrap(),
                saved
            );
        }
    }
}

#[tokio::test]
async fn references_reject_missing_or_malformed_selected_ids_without_leaking_mapping() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for reference in [
            json!({}),
            json!({"unrelated":"PRIVATE-FILE-ID"}),
            json!({"openai":null,"azure":null}),
            json!({"openai":7,"azure":7}),
            json!("PRIVATE-FILE-ID"),
        ] {
            let result = send(
                &server,
                azure,
                false,
                request(
                    json!([file(
                        json!({"type":"reference","reference":reference}),
                        "application/pdf"
                    )]),
                    azure,
                    json!({}),
                ),
            )
            .await;
            let error = result.unwrap_err();
            assert!(!error.contains("PRIVATE-FILE-ID"));
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn empty_reference_id_is_preserved_and_prefixes_are_provider_specific() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        let parts = json!([
            file(
                json!({"type":"reference","reference":{"openai":"","azure":""}}),
                "application/pdf"
            ),
            file(json!("file-legacy"), "application/pdf"),
            file(json!("assistant-legacy"), "application/pdf")
        ]);
        let body = send(&server, azure, false, request(parts, azure, json!({})))
            .await
            .unwrap();
        let content = &body["input"][0]["content"];
        assert_eq!(content[0], json!({"type":"input_file","file_id":""}));
        let (right, wrong, id) = if azure {
            (2, 1, "assistant-legacy")
        } else {
            (1, 2, "file-legacy")
        };
        assert_eq!(content[right], json!({"type":"input_file","file_id":id}));
        assert!(content[wrong].get("file_id").is_none());
        assert!(
            content[wrong]["file_data"]
                .as_str()
                .unwrap()
                .starts_with("data:application/pdf;base64,")
        );
    }
}

#[tokio::test]
async fn non_pdf_inline_ids_still_require_passthrough_but_references_do_not() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        let id = if azure {
            "assistant-legacy"
        } else {
            "file-legacy"
        };
        assert!(
            send(
                &server,
                azure,
                false,
                request(json!([file(json!(id), "text/csv")]), azure, json!({}))
            )
            .await
            .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        let body = send(
            &server,
            azure,
            false,
            request(
                json!([file(json!(id), "text/csv")]),
                azure,
                json!({"passThroughUnsupportedFiles":true}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            body["input"][0]["content"][0],
            json!({"type":"input_file","file_id":id})
        );
    }
}

#[tokio::test]
async fn tagged_text_files_fail_and_tool_result_file_fence_is_unchanged() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        assert!(
            send(
                &server,
                azure,
                false,
                request(
                    json!([file(
                        json!({"type":"text","text":"PRIVATE-TEXT"}),
                        "text/plain"
                    )]),
                    azure,
                    json!({"passThroughUnsupportedFiles":true})
                )
            )
            .await
            .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        let mut tool = request(
            json!([]),
            azure,
            json!({"passThroughUnsupportedFiles":true}),
        );
        tool.messages=serde_json::from_value(json!([{"role":"tool","content":[{"type":"tool-result","toolCallId":"call","toolName":"read","output":{"type":"content","value":[{"type":"file","data":{"type":"data","data":"JVBERg=="},"mediaType":"application/pdf"}]}}]}])).unwrap();
        assert!(send(&server, azure, false, tool).await.is_err());
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn in_process_bytes_and_urls_project_without_changing_the_protocol_forms() {
    let server = MockServer::start().await;
    let mut request = request(json!([]), false, json!({}));
    request.messages = vec![ModelMessage::User {
        content: UserMessageContent::Parts(vec![
            UserContentPart::File {
                data: FileData::Bytes(b"%PDF".to_vec()),
                media_type: "application/pdf".into(),
                filename: None,
                provider_options: None,
            },
            UserContentPart::Image {
                image: FileData::Url("https://example.invalid/img".parse().unwrap()),
                media_type: None,
                provider_options: None,
            },
        ]),
        kind: None,
        metadata: None,
        provider_options: None,
    }];
    let wire = serde_json::to_value(&request.messages).unwrap();
    assert_eq!(wire[0]["content"][0]["data"], "JVBERg==");
    assert_eq!(
        wire[0]["content"][1]["image"],
        "https://example.invalid/img"
    );
    let body = send(&server, false, false, request).await.unwrap();
    assert_eq!(body["input"][0]["content"][0]["filename"], "part-0.pdf");
    assert_eq!(
        body["input"][0]["content"][1]["image_url"],
        "https://example.invalid/img"
    );
}

#[tokio::test]
async fn top_level_inline_media_uses_source_signatures_and_bounded_id3_scan() {
    let server = MockServer::start().await;
    for (bytes, media) in [
        (b"GIF87a".as_slice(), "image/gif"),
        (b"GIF89a".as_slice(), "image/gif"),
        (b"\x89PNG".as_slice(), "image/png"),
        (b"\xff\xd8".as_slice(), "image/jpeg"),
        (b"RIFFxxxxWEBP".as_slice(), "image/webp"),
        (b"BMxxxx\0\0\0\0".as_slice(), "image/bmp"),
        (b"II*\0".as_slice(), "image/tiff"),
        (b"MM\0*".as_slice(), "image/tiff"),
        (b"\0\0\0\x20ftypavif".as_slice(), "image/avif"),
        (b"\0\0\0\x20ftypheic".as_slice(), "image/heic"),
        (b"%PDF".as_slice(), "application/pdf"),
        (b"\xff\xf0".as_slice(), "audio/aac"),
        (b"\xff\xf1".as_slice(), "audio/aac"),
        (b"\xff\xf8".as_slice(), "audio/aac"),
        (b"\xff\xf9".as_slice(), "audio/aac"),
        (b"\x40\x15\0\0".as_slice(), "audio/aac"),
        (b"\xff\xfb".as_slice(), "audio/mpeg"),
        (b"\xff\xfa".as_slice(), "audio/mpeg"),
        (b"\xff\xf3".as_slice(), "audio/mpeg"),
        (b"\xff\xf2".as_slice(), "audio/mpeg"),
        (b"\xff\xe3".as_slice(), "audio/mpeg"),
        (b"\xff\xe2".as_slice(), "audio/mpeg"),
        (b"RIFFxxxxWAVE".as_slice(), "audio/wav"),
        (b"OggS".as_slice(), "audio/ogg"),
        (b"fLaC".as_slice(), "audio/flac"),
        (b"\x1a\x45\xdf\xa3".as_slice(), "audio/webm"),
        (b"\0\0\0\x20ftyp".as_slice(), "audio/mp4"),
        (b"\0\0\0\x20ftyp".as_slice(), "video/mp4"),
        // The pinned generic MP4 signature precedes its QuickTime signature.
        (b"\0\0\0\x14ftypqt".as_slice(), "video/mp4"),
        (b"\x1a\x45\xdf\xa3".as_slice(), "video/webm"),
        (b"RIFF".as_slice(), "video/x-msvideo"),
    ] {
        let top = media.split('/').next().unwrap();
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        let body = send(
            &server,
            false,
            false,
            request(
                json!([file(json!(encoded), top)]),
                false,
                json!({"passThroughUnsupportedFiles":true}),
            ),
        )
        .await
        .unwrap();
        let field = if top == "image" {
            "image_url"
        } else {
            "file_data"
        };
        assert_eq!(
            body["input"][0]["content"][0][field],
            format!("data:{media};base64,{encoded}")
        );
    }
    let mut tagged = b"ID3\x04\0\0\0\0\0\x01X".to_vec();
    tagged.extend(b"\xff\xfb");
    let encoded = base64::engine::general_purpose::STANDARD.encode(&tagged);
    let body = send(
        &server,
        false,
        false,
        request(
            json!([file(json!(encoded), "audio/*")]),
            false,
            json!({"passThroughUnsupportedFiles":true}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        body["input"][0]["content"][0]["file_data"],
        format!("data:audio/mpeg;base64,{encoded}")
    );
}

#[tokio::test]
async fn unknown_subtypes_and_id3_frames_beyond_the_source_scan_fail_before_http() {
    let server = MockServer::start().await;
    for (media, data) in [
        ("image/*", json!("YWJj")),
        ("application", json!("%%%%")),
        ("text", json!("YWJj")),
        (
            "image/",
            json!({"type":"url","url":"https://example.invalid/image"}),
        ),
    ] {
        // Image URLs need no subtype; the inline cases must resolve one.
        let result = send(
            &server,
            false,
            false,
            request(
                json!([file(data, media)]),
                false,
                json!({"passThroughUnsupportedFiles":true}),
            ),
        )
        .await;
        if media == "image/" {
            assert!(result.is_ok());
        } else {
            assert!(result.is_err());
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
    let size = 128 * 1024 + 12;
    let mut data = vec![0u8; size + 10];
    data[..3].copy_from_slice(b"ID3");
    for (index, shift) in [21, 14, 7, 0].iter().enumerate() {
        data[6 + index] = ((size >> shift) & 0x7f) as u8;
    }
    data.extend_from_slice(b"\xff\xfb");
    let encoded = base64::engine::general_purpose::STANDARD.encode(data);
    assert!(
        send(
            &server,
            false,
            false,
            request(
                json!([file(json!(encoded), "audio")]),
                false,
                json!({"passThroughUnsupportedFiles":true})
            )
        )
        .await
        .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn azure_file_option_fallback_does_not_change_part_or_reference_identity() {
    let server = MockServer::start().await;
    let mut input = request(
        json!([file(json!("Y29sCg=="), "text/csv")]),
        true,
        json!({}),
    );
    input
        .provider_options
        .as_mut()
        .unwrap()
        .insert("openai".into(), json!({"passThroughUnsupportedFiles":true}));
    assert!(send(&server, true, false, input).await.is_err());
    assert!(server.received_requests().await.unwrap().is_empty());
    let mut image = file(json!("iVBORw=="), "image/png");
    image["providerOptions"] =
        json!({"openai":{"imageDetail":"low","promptCacheBreakpoint":{"mode":"explicit"}}});
    let input = request(json!([image]), true, json!({}));
    let body = send(&server, true, false, input).await.unwrap();
    assert!(body["input"][0]["content"][0].get("detail").is_none());
    assert!(
        body["input"][0]["content"][0]
            .get("prompt_cache_breakpoint")
            .is_none()
    );
    let mut input = request(
        json!([file(
            json!({"type":"reference","reference":{"openai":"file-openai","azure":"assistant-azure"}}),
            "application/pdf"
        )]),
        false,
        json!({}),
    );
    input
        .provider_options
        .as_mut()
        .unwrap()
        .insert("azure".into(), json!({"passThroughUnsupportedFiles":true}));
    let body = send(&server, false, false, input).await.unwrap();
    assert_eq!(body["input"][0]["content"][0]["file_id"], "file-openai");
}

#[tokio::test]
async fn inline_signature_decoding_matches_source_atob_but_preserves_encoded_payload() {
    let server = MockServer::start().await;
    for (encoded, media) in [
        ("iVBORx==", "image/png"),
        ("iVBORw", "image/png"),
        ("iVBORw==\n", "image/png"),
        ("_9g=", "image/jpeg"),
    ] {
        let body = send(
            &server,
            false,
            false,
            request(json!([file(json!(encoded), "image")]), false, json!({})),
        )
        .await
        .unwrap();
        assert_eq!(
            body["input"][0]["content"][0]["image_url"],
            format!("data:{media};base64,{encoded}")
        );
    }
}

#[tokio::test]
async fn inline_signature_decoding_rejects_malformed_existing_padding_before_http() {
    for encoded in ["iVBORw=", "iVBORw===", "iVBORw=\n", "iVBO=Rw="] {
        let server = MockServer::start().await;
        let result = send(
            &server,
            false,
            false,
            request(json!([file(json!(encoded), "image")]), false, json!({})),
        )
        .await;
        assert!(
            result.is_err(),
            "malformed source base64 accepted: {encoded}"
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}
