//! Source regressions: AI #18445/#21574/#22149; native shared Chat transport.
#![allow(clippy::result_large_err)]
use adam_model::{GeneratedPart, ModelResult};
use serde_json::{Value, json};
fn call(index: Option<u64>, id: Option<&str>, name: Option<&str>, args: Option<&str>) -> Value {
    let mut value = json!({"function":{}});
    if let Some(index) = index {
        value["index"] = json!(index);
    }
    if let Some(id) = id {
        value["id"] = json!(id);
    }
    if let Some(name) = name {
        value["function"]["name"] = json!(name);
    }
    if let Some(args) = args {
        value["function"]["arguments"] = json!(args);
    }
    value
}
async fn collect(deltas: Vec<Value>) -> ModelResult<Vec<(String, String, String)>> {
    let mut events: Vec<_> = deltas
        .into_iter()
        .map(|delta| {
            Ok(adam_model::sse::SseEvent {
                data: json!({"choices":[{"delta":{"tool_calls":[delta]}}]}).to_string(),
                ..Default::default()
            })
        })
        .collect();
    events.extend([
        Ok(adam_model::sse::SseEvent {
            data: json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}).to_string(),
            ..Default::default()
        }),
        Ok(adam_model::sse::SseEvent {
            data: "[DONE]".into(),
            ..Default::default()
        }),
    ]);
    let stream = adam_model::providers::openai_chat::parse_chat_stream(
        "compatible",
        futures::stream::iter(events),
        None,
    );
    let result = adam_model::model::collect_stream(stream).await?;
    Ok(result
        .content
        .into_iter()
        .filter_map(|part| match part {
            GeneratedPart::ToolCall {
                tool_call_id,
                tool_name,
                raw_input,
                ..
            } => Some((tool_call_id, tool_name, raw_input)),
            _ => None,
        })
        .collect())
}
fn unique_usable(calls: &[(String, String, String)]) {
    let ids: std::collections::BTreeSet<_> = calls.iter().map(|call| call.0.as_str()).collect();
    assert_eq!(ids.len(), calls.len());
    assert!(ids.iter().all(|id| !id.trim().is_empty()));
}

#[tokio::test]
async fn moonshot_parallel_calls_use_position_for_missing_or_null_indices_only_in_its_profile() {
    use adam_model::providers::OpenAiChatModel;
    use adam_model::{LanguageModel, ModelRequest};
    use adam_protocol::ModelMessage;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
    let server = MockServer::start().await;
    for null_indices in [false, true] {
        for provider in ["moonshotai.chat", "openai.chat", "compatible"] {
            server.reset().await;
            let mut batches = vec![
                vec![
                    call(None, Some("weather_0"), Some("weather"), Some("")),
                    call(None, Some("time_1"), Some("time"), Some("")),
                ],
                vec![
                    call(None, None, None, Some("{\"location\":")),
                    call(None, None, None, Some("{\"zone\":")),
                ],
                vec![
                    call(None, None, None, Some("\"San Francisco\"}")),
                    call(None, None, None, Some("\"UTC\"}")),
                ],
            ];
            if null_indices {
                for calls in &mut batches {
                    for delta in calls {
                        delta["index"] = Value::Null;
                    }
                }
            }
            let mut frames = batches
                .into_iter()
                .map(|calls| {
                    format!(
                        "data: {}\n\n",
                        json!({"choices":[{"delta":{"tool_calls":calls}}]})
                    )
                })
                .collect::<String>();
            frames.push_str("data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n");
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_raw(frames, "text/event-stream"))
                .mount(&server)
                .await;
            let model = OpenAiChatModel::new("kimi-k2.5", "fixture")
                .with_base_url(server.uri())
                .with_provider(provider, "moonshotai");
            let result = model
                .generate(ModelRequest::new(vec![ModelMessage::user_text(
                    "weather and time",
                )]))
                .await
                .unwrap();
            let calls: Vec<_> = result
                .content
                .iter()
                .filter_map(|part| {
                    if let GeneratedPart::ToolCall {
                        tool_call_id,
                        tool_name,
                        raw_input,
                        ..
                    } = part
                    {
                        Some((
                            tool_call_id.as_str(),
                            tool_name.as_str(),
                            raw_input.as_str(),
                        ))
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].0, "weather_0");
            assert_eq!(calls[1].0, "time_1");
            if provider == "moonshotai.chat" {
                assert_eq!(calls[0].2, "{\"location\":\"San Francisco\"}");
                assert_eq!(calls[1].2, "{\"zone\":\"UTC\"}");
            } else {
                // Frozen generic/direct adapters do not infer position from ambiguous frames.
                assert_eq!(calls[0].2, "");
                assert_eq!(calls[1].2, "");
            }
        }
    }
}
#[tokio::test]
async fn repeated_or_missing_ids_and_reused_indices_keep_complete_and_partial_calls_separate() {
    for id in [None, Some("dup")] {
        for last in ["{\"value\":2}", "{\"value\":"] {
            let calls = collect(vec![
                call(Some(0), id, Some("same"), Some("{\"value\":1}")),
                call(Some(0), id, Some("same"), Some(last)),
            ])
            .await
            .unwrap();
            assert_eq!(
                calls.iter().map(|v| v.2.as_str()).collect::<Vec<_>>(),
                vec!["{\"value\":1}", last]
            );
            unique_usable(&calls);
        }
    }
}
#[tokio::test]
async fn idless_different_and_repeated_names_survive_reused_index_without_type() {
    let names = ["read", "write", "read"];
    let calls = collect(
        names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                call(
                    Some(0),
                    None,
                    Some(name),
                    Some(&format!("{{\"value\":{i}}}")),
                )
            })
            .collect(),
    )
    .await
    .unwrap();
    assert_eq!(
        calls.iter().map(|v| v.1.as_str()).collect::<Vec<_>>(),
        names
    );
    unique_usable(&calls);
}
#[tokio::test]
async fn changed_blank_and_repeated_labels_keep_original_identity_and_name() {
    for id in [None, Some(""), Some("   "), Some("alias"), Some("original")] {
        for name in [None, Some(""), Some("   "), Some("lookup")] {
            let calls = collect(vec![
                call(
                    Some(7),
                    Some("original"),
                    Some("lookup"),
                    Some("{\"value\":"),
                ),
                call(Some(7), id, name, Some("1}")),
            ])
            .await
            .unwrap();
            assert_eq!(
                calls,
                vec![("original".into(), "lookup".into(), "{\"value\":1}".into())]
            );
        }
    }
}
#[tokio::test]
async fn completed_and_incomplete_same_name_calls_with_empty_openings_and_aliases_stay_distinct() {
    for continuation_id in [false, true] {
        let calls = collect(vec![
            call(Some(0), Some("first"), Some("lookup"), Some("")),
            call(
                Some(0),
                continuation_id.then_some("first"),
                None,
                Some("{\"value\":1}"),
            ),
            call(Some(0), Some("second"), Some("lookup"), Some("")),
            call(
                Some(0),
                continuation_id.then_some("second"),
                None,
                Some("{\"value\":2}"),
            ),
        ])
        .await
        .unwrap();
        assert_eq!(
            calls,
            vec![
                ("first".into(), "lookup".into(), "{\"value\":1}".into()),
                ("second".into(), "lookup".into(), "{\"value\":2}".into())
            ]
        );
    }
    for empty in [None, Some(""), Some(" \n")] {
        let calls = collect(vec![
            call(Some(0), Some("first"), Some("lookup"), Some("{\"value\":")),
            call(Some(0), Some("alias"), Some("lookup"), empty),
            call(Some(0), Some("alias"), None, Some("1}")),
        ])
        .await
        .unwrap();
        assert_eq!(
            calls,
            vec![(
                "first".into(),
                "lookup".into(),
                format!("{{\"value\":{}1}}", empty.unwrap_or(""))
            )]
        );
    }
}
#[tokio::test]
async fn unlabeled_deltas_only_reach_the_sole_incomplete_call_and_ambiguity_is_ignored() {
    let calls = collect(vec![
        call(Some(0), Some("first"), Some("lookup"), Some("")),
        call(None, None, None, Some("{\"value\":1}")),
        call(Some(1), Some("second"), Some("lookup"), Some("")),
        call(None, None, None, Some("{\"value\":2}")),
        call(None, None, None, Some("ambiguous")),
    ])
    .await
    .unwrap();
    assert_eq!(
        calls.iter().map(|v| v.2.as_str()).collect::<Vec<_>>(),
        vec!["{\"value\":1}", "{\"value\":2}"]
    );
    for by_id in [false, true] {
        let calls = collect(vec![
            call(Some(0), Some("dup"), Some("read"), Some("{}")),
            call(Some(0), Some("dup"), Some("write"), Some("{}")),
            call(
                if by_id { None } else { Some(0) },
                if by_id { Some("dup") } else { None },
                None,
                Some("bad"),
            ),
        ])
        .await
        .unwrap();
        assert_eq!(
            calls.iter().map(|v| v.2.as_str()).collect::<Vec<_>>(),
            vec!["{}", "{}"]
        );
        unique_usable(&calls);
    }
}
#[tokio::test]
async fn indexed_calls_sort_but_mixed_indices_keep_insertion_order_and_whitespace_is_preserved() {
    for (index, expected) in [
        (Some(2), vec!["second", "first"]),
        (None, vec!["first", "second"]),
    ] {
        let calls = collect(vec![
            call(index, Some(" first "), Some("first"), Some("{}")),
            call(Some(0), Some("second"), Some("second"), Some("{}")),
        ])
        .await
        .unwrap();
        assert_eq!(
            calls.iter().map(|v| v.1.as_str()).collect::<Vec<_>>(),
            expected
        );
        assert!(calls.iter().any(|v| v.0 == " first "));
    }
}
#[tokio::test]
async fn nested_structures_scalars_and_parsable_prefixes_never_finalize_early() {
    for (first, second, expected) in [
        ("1", "2", "12"),
        (
            "{\"value\":",
            "{\"nested\":true}}",
            "{\"value\":{\"nested\":true}}",
        ),
        (
            "{\"value\":1}",
            ",\"extra\":2}",
            "{\"value\":1},\"extra\":2}",
        ),
    ] {
        let calls = collect(vec![
            call(Some(0), Some("id"), Some("lookup"), Some(first)),
            call(Some(0), Some("id"), Some("lookup"), Some(second)),
        ])
        .await
        .unwrap();
        assert_eq!(calls, vec![("id".into(), "lookup".into(), expected.into())]);
    }
}
#[tokio::test]
async fn unmatched_blank_names_do_not_create_calls_and_late_names_keep_buffered_arguments() {
    for blank in ["", "   "] {
        let calls = collect(vec![
            call(Some(0), Some("valid"), Some("lookup"), Some("{}")),
            call(Some(1), Some("blank"), Some(blank), Some("{}")),
        ])
        .await
        .unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "valid");
    }
    let calls = collect(vec![
        call(Some(3), Some("id"), None, Some("{\"value\":")),
        call(Some(3), None, Some("lookup"), Some("1}")),
    ])
    .await
    .unwrap();
    assert_eq!(
        calls,
        vec![("id".into(), "lookup".into(), "{\"value\":1}".into())]
    );
    assert!(
        collect(vec![call(Some(0), Some("id"), None, Some("{}"))])
            .await
            .is_err()
    );
}
