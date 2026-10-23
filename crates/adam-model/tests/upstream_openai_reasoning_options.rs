//! Source-derived request controls from AI #21418/#21421/#21422/#21518/#22304.
//! Azure factory/transport qualification remains a separately owned prerequisite.
#![allow(clippy::result_large_err)]
use adam_model::providers::{OpenAiChatModel, OpenAiResponsesModel};
use adam_model::{GenerateResult, LanguageModel, ModelRequest, ModelResult};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn user() -> Value {
    json!({"role":"user","content":"Continue"})
}
fn update(effort: Value) -> Value {
    json!({"role":"system","content":"","providerOptions":{"openai":{"reasoningEffortUpdate":effort}}})
}
fn stored_reasoning() -> Value {
    json!({"role":"assistant","content":[{"type":"reasoning","text":"Earlier reasoning","providerOptions":{"openai":{"itemId":"rs_previous"}}}]})
}
fn request(messages: Value, options: Value) -> ModelRequest {
    let mut request = ModelRequest::new(serde_json::from_value(messages).unwrap());
    request.provider_options = serde_json::from_value(json!({"openai":options})).unwrap();
    request
}

async fn send(
    server: &MockServer,
    id: &str,
    responses: bool,
    stream: bool,
    mut request: ModelRequest,
) -> ModelResult<(GenerateResult, Value)> {
    server.reset().await;
    let response = match (responses, stream) {
        (true, true) => ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n", "text/event-stream"),
        (true, false) => ResponseTemplate::new(200).set_body_json(json!({"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}})),
        (false, true) => ResponseTemplate::new(200).set_body_raw("data: {\"choices\":[{\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", "text/event-stream"),
        (false, false) => ResponseTemplate::new(200).set_body_json(json!({"choices":[{"message":{"content":"OK"},"finish_reason":"stop"}]})),
    };
    Mock::given(method("POST"))
        .and(path(if responses {
            "/responses"
        } else {
            "/chat/completions"
        }))
        .respond_with(response)
        .mount(server)
        .await;
    request
        .provider_options
        .as_mut()
        .unwrap()
        .get_mut("openai")
        .unwrap()["stream"] = json!(stream);
    let result = if responses {
        OpenAiResponsesModel::new(id, "fixture")
            .with_base_url(server.uri())
            .generate(request)
            .await
    } else {
        OpenAiChatModel::new(id, "fixture")
            .with_base_url(server.uri())
            .generate(request)
            .await
    }?;
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    let body = serde_json::from_slice(&calls[0].body).unwrap();
    Ok((result, body))
}

#[tokio::test]
async fn request_deduplication_uses_projected_system_history() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let messages = json!([{"role":"system","content":"Removed instructions"},update(json!("high")),user()]);
        let options = json!({"reasoningEffort":"low","reasoningEffortUpdate":"high","systemMessageMode":"remove"});
        let request = request(messages.clone(), options.clone());
        let (result, body) = send(&server, "gpt-6-astra", true, stream, request.clone())
            .await
            .unwrap();
        assert_eq!(
            body["input"],
            json!([{"type":"configuration_update","reasoning":{"effort":"high"}},{"role":"user","content":[{"type":"input_text","text":"Continue"}]}])
        );
        assert_eq!(body["reasoning"]["effort"], "low");
        assert_eq!(result.warnings.len(), 1);
        assert!(result.warnings[0].contains("system") && result.warnings[0].contains("removed"));
        assert_eq!(serde_json::to_value(&request.messages).unwrap(), messages);
        assert_eq!(
            request.provider_namespace("openai").unwrap(),
            options.as_object().unwrap()
        );
    }
}

#[tokio::test]
async fn removed_or_stored_items_cannot_hide_adjacent_updates() {
    let server = MockServer::start().await;
    for (separator, options) in [
        (
            json!({"role":"system","content":"Removed"}),
            json!({"systemMessageMode":"remove"}),
        ),
        (
            stored_reasoning(),
            json!({"previousResponseId":"resp_previous"}),
        ),
        (stored_reasoning(), json!({"conversation":"conv_previous"})),
    ] {
        for effort in ["high", "low"] {
            let request = request(
                json!([
                    update(json!("high")),
                    separator,
                    update(json!(effort)),
                    user()
                ]),
                options.clone(),
            );
            let result = send(&server, "gpt-6-astra", true, false, request).await;
            assert!(
                result.is_err(),
                "serialized adjacency must fail before HTTP"
            );
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn invalid_request_and_message_update_values_never_dispatch() {
    let server = MockServer::start().await;
    for carrier in ["request", "message"] {
        for value in [
            json!("minimal"),
            json!(null),
            json!(false),
            json!(1),
            json!("unlimited"),
            json!([]),
            json!({}),
        ] {
            let request = if carrier == "request" {
                request(json!([user()]), json!({"reasoningEffortUpdate":value}))
            } else {
                request(json!([update(value.clone()), user()]), json!({}))
            };
            let result = send(&server, "gpt-6-luna", true, false, request).await;
            assert!(
                result.is_err(),
                "invalid {carrier} update {value} must fail"
            );
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn none_updates_preserve_initial_effort_and_model_specific_policy() {
    let server = MockServer::start().await;
    for id in ["gpt-6-sol", "gpt-6-luna"] {
        for stream in [false, true] {
            for carrier in ["message", "request"] {
                let (messages, options) = if carrier == "message" {
                    (
                        json!([
                            user(),
                            update(json!("none")),
                            user(),
                            update(json!("low")),
                            user()
                        ]),
                        json!({"reasoningEffort":"low","reasoningSummary":null}),
                    )
                } else {
                    (
                        json!([update(json!("none")), user()]),
                        json!({"reasoningEffort":"low","reasoningEffortUpdate":"none","reasoningSummary":null}),
                    )
                };
                let (result, body) = send(&server, id, true, stream, request(messages, options))
                    .await
                    .unwrap();
                assert_eq!(body["reasoning"], json!({"effort":"low"}));
                let updates: Vec<_> = body["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|v| v["type"] == "configuration_update")
                    .map(|v| v["reasoning"]["effort"].clone())
                    .collect();
                assert_eq!(
                    updates,
                    if carrier == "message" {
                        vec![json!("none"), json!("low")]
                    } else {
                        vec![json!("none")]
                    }
                );
                assert!(result.warnings.is_empty());
            }
        }
    }
    let (result, body) = send(
        &server,
        "gpt-6-astra",
        true,
        false,
        request(
            json!([user(), update(json!("low")), user()]),
            json!({"reasoningEffort":"medium","reasoningEffortUpdate":"none"}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(body["reasoning"]["effort"], "medium");
    assert_eq!(body["input"][1]["reasoning"]["effort"], "low");
    assert_eq!(result.warnings.len(), 1);
    assert!(result.warnings[0].contains("reasoningEffortUpdate"));
    assert!(
        send(
            &server,
            "gpt-6-astra",
            true,
            false,
            request(json!([user(), update(json!("none")), user()]), json!({}))
        )
        .await
        .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn valid_but_unsupported_request_updates_warn_while_history_rejects() {
    let server = MockServer::start().await;
    for (id, options) in [
        ("gpt-5.6", json!({})),
        ("custom", json!({"forceReasoning":true})),
        ("gpt-6-astra", json!({"reasoningMode":"pro"})),
        ("gpt-6-astra", json!({"truncation":"auto"})),
        ("gpt-6-astra", json!({"contextManagement":[]})),
        (
            "gpt-6-astra",
            json!({"contextManagement":[{"type":"compaction","compactThreshold":1000}]}),
        ),
    ] {
        let mut options = options;
        options["reasoningEffortUpdate"] = json!("low");
        let (result, body) = send(
            &server,
            id,
            true,
            false,
            request(json!([user()]), options.clone()),
        )
        .await
        .unwrap();
        assert!(
            body["input"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v["type"] != "configuration_update")
        );
        assert_eq!(
            result
                .warnings
                .iter()
                .filter(|w| w.contains("reasoningEffortUpdate"))
                .count(),
            1
        );
        assert!(body.get("reasoningEffortUpdate").is_none());
        options
            .as_object_mut()
            .unwrap()
            .remove("reasoningEffortUpdate");
        assert!(
            send(
                &server,
                id,
                true,
                false,
                request(json!([update(json!("low")), user()]), options)
            )
            .await
            .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn continuation_filters_reasoning_and_maps_authored_previous_response_id() {
    let server = MockServer::start().await;
    for (options, field, value) in [
        (
            json!({"previousResponseId":"resp_previous"}),
            "previous_response_id",
            "resp_previous",
        ),
        (
            json!({"conversation":"conv_previous"}),
            "conversation",
            "conv_previous",
        ),
    ] {
        for stream in [false, true] {
            let mut options = options.clone();
            options["reasoningEffort"] = json!("low");
            let messages = json!([stored_reasoning(), update(json!("high")), user()]);
            let (result, body) = send(
                &server,
                "gpt-6-astra",
                true,
                stream,
                request(messages, options),
            )
            .await
            .unwrap();
            assert_eq!(body[field], value);
            assert!(body.get("previousResponseId").is_none());
            assert_eq!(body["input"].as_array().unwrap().len(), 2);
            assert_eq!(
                body["input"][0],
                json!({"type":"configuration_update","reasoning":{"effort":"high"}})
            );
            assert_eq!(body["reasoning"]["effort"], "low");
            assert!(result.warnings.is_empty());
        }
    }
}

#[tokio::test]
async fn continuation_keeps_plain_function_call_output_pairing() {
    let server = MockServer::start().await;
    for conversation in [false, true] {
        let messages = json!([
            {"role":"assistant","content":[{"type":"text","text":"Earlier","providerOptions":{"openai":{"itemId":"msg_previous"}}},{"type":"reasoning","text":"Earlier reasoning","providerOptions":{"openai":{"itemId":"rs_previous"}}},{"type":"tool-call","toolCallId":"call_previous","toolName":"lookup","input":{"x":1},"providerOptions":{"openai":{"itemId":"fc_previous"}}}]},
            {"role":"tool","content":[{"type":"tool-result","toolCallId":"call_previous","toolName":"lookup","output":{"type":"json","value":{"ok":true}}}]},update(json!("high")),user()
        ]);
        let options = if conversation {
            json!({"conversation":"conv_previous","store":true})
        } else {
            json!({"previousResponseId":"resp_previous","store":false})
        };
        let (_, body) = send(
            &server,
            "gpt-6-astra",
            true,
            false,
            request(messages, options),
        )
        .await
        .unwrap();
        let input = body["input"].as_array().unwrap();
        assert!(input.iter().all(|v| v["type"] != "reasoning"));
        assert_eq!(
            input
                .iter()
                .filter(|v| v["type"] == "function_call")
                .count(),
            usize::from(!conversation)
        );
        let output = input
            .iter()
            .find(|v| v["type"] == "function_call_output")
            .unwrap();
        assert_eq!(output["call_id"], "call_previous");
        assert_eq!(output["output"], "{\"ok\":true}");
        if !conversation {
            let call = input.iter().find(|v| v["type"] == "function_call").unwrap();
            assert_eq!(call["call_id"], output["call_id"]);
            assert_eq!(call["name"], "lookup");
            assert!(call.get("id").is_none());
        } else {
            assert!(input.iter().all(|v| v["role"] != "assistant"));
        }
    }
}

#[tokio::test]
async fn compaction_controls_project_after_the_complete_history() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        let (_,body)=send(&server,"gpt-6-astra",true,stream,request(json!([update(json!("high")),user()]),json!({"reasoningMode":"standard","truncation":"disabled","compactionTrigger":true}))).await.unwrap();
        assert_eq!(
            body["input"].as_array().unwrap().last().unwrap(),
            &json!({"type":"compaction_trigger"})
        );
        assert!(body.get("compactionTrigger").is_none());
        assert_eq!(body["reasoning"]["mode"], "standard");
    }
    for value in [
        json!([]),
        json!([{"type":"compaction","compactThreshold":1000}]),
    ] {
        let (_, body) = send(
            &server,
            "gpt-6-astra",
            true,
            false,
            request(json!([user()]), json!({"contextManagement":value})),
        )
        .await
        .unwrap();
        let expected = if value.as_array().unwrap().is_empty() {
            json!([])
        } else {
            json!([{"type":"compaction","compact_threshold":1000}])
        };
        assert_eq!(body["context_management"], expected);
        assert!(body.get("contextManagement").is_none());
    }
}

#[tokio::test]
async fn sampling_and_logprobs_follow_all_six_source_update_carriers() {
    let server = MockServer::start().await;
    let cases = [
        (
            json!([user()]),
            json!({"reasoningEffort":"none","reasoningEffortUpdate":"low"}),
            false,
        ),
        (
            json!([user()]),
            json!({"reasoningEffort":"low","reasoningEffortUpdate":"none"}),
            true,
        ),
        (
            json!([user(), update(json!("low")), user()]),
            json!({"reasoningEffort":"none"}),
            false,
        ),
        (
            json!([
                user(),
                update(json!("low")),
                user(),
                update(json!("none")),
                user()
            ]),
            json!({"reasoningEffort":"none"}),
            true,
        ),
        (
            json!([user(), update(json!("low")), user()]),
            json!({"reasoningEffort":"low","reasoningEffortUpdate":"none"}),
            false,
        ),
        (json!([update(json!("none")), user()]), json!({}), true),
    ];
    for id in ["gpt-6-sol", "gpt-6-luna"] {
        for stream in [false, true] {
            for (messages, options, supported) in &cases {
                let mut options = options.clone();
                options["reasoningSummary"] = Value::Null;
                options["top_p"] = json!(0.9);
                options["logprobs"] = json!(2);
                options["include"] = json!([
                    "message.output_text.logprobs",
                    "reasoning.encrypted_content"
                ]);
                let initial = options
                    .get("reasoningEffort")
                    .cloned()
                    .unwrap_or(Value::Null);
                let mut request = request(messages.clone(), options);
                request.temperature = Some(0.0);
                let (result, body) = send(&server, id, true, stream, request).await.unwrap();
                assert_eq!(body["reasoning"]["effort"], initial);
                assert_eq!(body.get("temperature"), supported.then_some(&json!(0.0)));
                assert_eq!(body.get("top_p"), supported.then_some(&json!(0.9)));
                assert_eq!(body.get("top_logprobs"), supported.then_some(&json!(2)));
                assert!(body.get("logprobs").is_none());
                assert_eq!(
                    body["include"],
                    if *supported {
                        json!([
                            "message.output_text.logprobs",
                            "reasoning.encrypted_content"
                        ])
                    } else {
                        json!(["reasoning.encrypted_content"])
                    }
                );
                assert_eq!(result.warnings.len(), if *supported { 0 } else { 3 });
                if !supported {
                    assert_eq!(
                        result
                            .warnings
                            .iter()
                            .filter(|w| w.contains("logprobs"))
                            .count(),
                        1
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn canonical_logprobs_types_and_native_chat_legacy_scope_are_explicit() {
    let server = MockServer::start().await;
    for value in [
        json!(true),
        json!(false),
        json!(1),
        json!(2),
        json!(20),
        json!(1.5),
    ] {
        let enabled = value != json!(false);
        let count = if value == json!(true) {
            json!(20)
        } else {
            value.clone()
        };
        let (result, body) = send(
            &server,
            "fixture",
            true,
            false,
            request(json!([user()]), json!({"logprobs":value})),
        )
        .await
        .unwrap();
        assert_eq!(body.get("top_logprobs"), enabled.then_some(&count));
        assert!(body.get("logprobs").is_none());
        assert_eq!(
            body.get("include"),
            enabled.then_some(&json!(["message.output_text.logprobs"]))
        );
        assert!(result.warnings.is_empty());
        let (_, chat) = send(
            &server,
            "fixture",
            false,
            false,
            request(json!([user()]), json!({"logprobs":value})),
        )
        .await
        .unwrap();
        assert_eq!(chat.get("logprobs"), enabled.then_some(&json!(true)));
        let chat_count = if value == json!(true) {
            json!(0)
        } else {
            value.clone()
        };
        assert_eq!(chat.get("top_logprobs"), enabled.then_some(&chat_count));
    }
    let (_, body) = send(
        &server,
        "fixture",
        false,
        false,
        request(json!([user()]), json!({"logprobs":2})),
    )
    .await
    .unwrap();
    assert_eq!(body["logprobs"], true);
    assert_eq!(body["top_logprobs"], 2);
    for id in ["gpt-6-sol", "gpt-6-luna"] {
        let mut request = request(
            json!([user()]),
            json!({"reasoningEffort":"none","logprobs":2,"top_p":0.9}),
        );
        request.temperature = Some(0.0);
        let (result, body) = send(&server, id, false, false, request).await.unwrap();
        assert_eq!(body["temperature"], 0.0);
        assert_eq!(body["top_p"], 0.9);
        assert_eq!(body["logprobs"], true);
        assert!(body.get("top_logprobs").is_none());
        assert_eq!(result.warnings.len(), 1);
        assert!(result.warnings[0].contains("top_logprobs"));
    }
    let (_, body) = send(
        &server,
        "fixture",
        true,
        false,
        request(json!([user()]), json!({"top_logprobs":2})),
    )
    .await
    .unwrap();
    assert_eq!(body["top_logprobs"], 2);
    let mut unrelated = ModelRequest::new(vec![ModelMessage::user_text("Keep opaque options")]);
    unrelated.provider_options = serde_json::from_value(json!({"gateway":{"logprobs":2}})).unwrap();
    let body = OpenAiChatModel::new("gpt-6-sol", "fixture")
        .with_provider("gateway", "gateway")
        .build_body(&unrelated)
        .unwrap();
    assert_eq!(body["logprobs"], 2);
}

#[tokio::test]
async fn malformed_authored_projection_options_fail_before_http() {
    let server = MockServer::start().await;
    for options in [
        json!({"logprobs":0}),
        json!({"logprobs":21}),
        json!({"logprobs":"2"}),
        json!({"logprobs":null}),
        json!({"previousResponseId":42}),
        json!({"contextManagement":false}),
        json!({"contextManagement":[{"type":"unknown","compactThreshold":1000}]}),
        json!({"compactionTrigger":"true"}),
    ] {
        assert!(
            send(
                &server,
                "gpt-6-sol",
                true,
                false,
                request(json!([user()]), options.clone())
            )
            .await
            .is_err(),
            "{options}"
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn unsupported_logprobs_remove_the_empty_include_and_warn_once() {
    let server = MockServer::start().await;
    for options in [
        json!({"logprobs":true}),
        json!({"include":["message.output_text.logprobs"]}),
        json!({"logprobs":false,"include":["message.output_text.logprobs"]}),
    ] {
        let (result, body) = send(
            &server,
            "gpt-6-astra",
            true,
            false,
            request(json!([user()]), options),
        )
        .await
        .unwrap();
        assert!(body.get("include").is_none());
        assert!(body.get("top_logprobs").is_none());
        assert!(body.get("logprobs").is_none());
        assert_eq!(result.warnings.len(), 1);
        assert!(result.warnings[0].contains("logprobs"));
    }
}

#[tokio::test]
async fn legacy_reasoners_keep_logprobs_while_sampling_remains_unsupported() {
    let server = MockServer::start().await;
    for (id, force) in [("gpt-5.1", false), ("o3", false), ("custom", true)] {
        for stream in [false, true] {
            let mut req = request(
                json!([user()]),
                json!({
                    "reasoningEffort":"high", "logprobs":2, "top_p":0.9,
                    "include":["reasoning.encrypted_content"]
                }),
            );
            if force {
                req.provider_options
                    .as_mut()
                    .unwrap()
                    .get_mut("openai")
                    .unwrap()["forceReasoning"] = json!(true);
            }
            req.temperature = Some(0.0);
            let (result, body) = send(&server, id, true, stream, req).await.unwrap();
            assert_eq!(body["top_logprobs"], 2, "{id}");
            assert_eq!(
                body["include"],
                json!([
                    "reasoning.encrypted_content",
                    "message.output_text.logprobs"
                ])
            );
            assert!(body.get("logprobs").is_none());
            assert!(body.get("temperature").is_none());
            assert!(body.get("top_p").is_none());
            assert_eq!(result.warnings.len(), 2);
            assert!(
                result
                    .warnings
                    .iter()
                    .all(|warning| !warning.contains("logprobs"))
            );
        }
    }
}

#[tokio::test]
async fn continuation_filtering_preserves_ordinary_grouped_reasoning_without_a_chain() {
    let server = MockServer::start().await;
    let messages = json!([{"role":"assistant","content":[
        {"type":"reasoning","text":"First","providerOptions":{"openai":{"itemId":"rs_first","reasoningEncryptedContent":"old"}}},
        {"type":"reasoning","text":"Second","providerOptions":{"openai":{"itemId":"rs_first","reasoningEncryptedContent":"latest"}}},
        {"type":"reasoning","text":"","providerOptions":{"openai":{"itemId":"rs_encrypted","reasoningEncryptedContent":"encrypted-only"}}},
        {"type":"text","text":"Visible","providerOptions":{"openai":{"phase":"final_answer"}}},
        {"type":"reasoning","text":"Unidentified reasoning"}
    ]}, user()]);
    for stream in [false, true] {
        let (result, body) = send(
            &server,
            "gpt-6-sol",
            true,
            stream,
            request(messages.clone(), json!({})),
        )
        .await
        .unwrap();
        assert_eq!(
            body["input"],
            json!([
                {"type":"reasoning","summary":[{"type":"summary_text","text":"First"},{"type":"summary_text","text":"Second"}],"encrypted_content":"latest"},
                {"type":"reasoning","summary":[],"encrypted_content":"encrypted-only"},
                {"role":"assistant","content":[{"type":"output_text","text":"Visible"}],"phase":"final_answer"},
                {"role":"user","content":[{"type":"input_text","text":"Continue"}]}
            ])
        );
        assert_eq!(result.warnings.len(), 1);
        assert!(result.warnings[0].contains("Non-OpenAI reasoning"));
    }
}

#[tokio::test]
async fn legacy_projection_validation_and_o_series_service_tiers_remain_explicit() {
    let server = MockServer::start().await;
    for (id, tier) in [
        ("o3", "flex"),
        ("o3-mini", "priority"),
        ("gpt-4o", "priority"),
    ] {
        let (result, body) = send(
            &server,
            id,
            true,
            false,
            request(json!([user()]), json!({"serviceTier":tier})),
        )
        .await
        .unwrap();
        assert_eq!(body["service_tier"], tier);
        assert!(result.warnings.is_empty());
    }
    for options in [
        json!({"reasoning":"invalid"}),
        json!({"logprobs":true,"include":{}}),
    ] {
        assert!(
            send(
                &server,
                "gpt-6-sol",
                true,
                false,
                request(json!([user()]), options)
            )
            .await
            .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn nullish_include_accepts_canonical_logprobs_without_losing_count() {
    let server = MockServer::start().await;
    for value in [json!(true), json!(2)] {
        let (result, body) = send(
            &server,
            "gpt-6-sol",
            true,
            false,
            request(
                json!([user()]),
                json!({"reasoningEffort":"none","logprobs":value,"include":null}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            body["top_logprobs"],
            if value == json!(true) {
                json!(20)
            } else {
                value
            }
        );
        assert_eq!(body["include"], json!(["message.output_text.logprobs"]));
        assert!(result.warnings.is_empty());
    }
}
