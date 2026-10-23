//! Native OpenAI Chat uses #21348's helper before the pinned output boundaries.
use adam_model::providers::OpenAiChatModel;
use adam_model::{LanguageModel, ModelError, ModelRequest};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn fixture_server() -> MockServer {
    // Pooled Wiremock origins can inherit connections from another test runtime.
    MockServer::builder().start().await
}

fn sse_response(body: String) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        // Fixture requests must not retain an exiting runtime's dispatch task.
        .insert_header("connection", "close")
        .set_body_string(body)
}

async fn failure(prefix: Vec<Value>, error: Value, compatible: bool) -> ModelError {
    let server = fixture_server().await;
    let body = prefix
        .into_iter()
        .chain([json!({"error":error})])
        .map(|value| format!("data: {value}\n\n"))
        .collect::<String>();
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(sse_response(body))
        .expect(1)
        .mount(&server)
        .await;
    model_error(&server, compatible, None).await
}

async fn model_error(server: &MockServer, compatible: bool, stage: Option<&str>) -> ModelError {
    let mut model = OpenAiChatModel::new("fixture", "synthetic-key").with_base_url(server.uri());
    if compatible {
        model = model.with_provider("tuara.chat", "tuara");
    }
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("synthetic prompt")]);
    if let Some(stage) = stage {
        request
            .headers
            .insert("x-fixture-stage".into(), stage.into());
    }
    model.generate(request).await.unwrap_err()
}

#[tokio::test]
async fn native_early_errors_preserve_helper_status_retryability_and_raw_error() {
    for (raw, status, retryable) in [
        (
            json!({"message":"failed","code":null,"type":"server_error"}),
            500,
            true,
        ),
        (
            json!({"message":"quota","code":"insufficient_quota"}),
            429,
            false,
        ),
        (
            json!({"message":"limit","type":"rate_limit_error"}),
            429,
            true,
        ),
        (json!({"message":"denied","code":401}), 401, false),
        (json!({"code":"insufficient_quota"}), 500, true),
    ] {
        let error = failure(vec![], raw.clone(), false).await;
        assert_eq!(error.status_code(), Some(status), "{raw}");
        assert_eq!(error.is_retryable(), retryable, "{raw}");
        let ModelError::ApiCall { data, body, .. } = error else {
            panic!("typed helper error")
        };
        assert_eq!(data, Some(raw.clone()));
        assert_eq!(body, raw.to_string());
    }
}

#[tokio::test]
async fn metadata_and_empty_deltas_do_not_end_native_early_error_detection() {
    let error = failure(vec![
        json!({"id":"chat1","model":"fixture","created":1,"choices":[]}),
        json!({"choices":[{"delta":{"role":"assistant","content":"","tool_calls":[],"annotations":[]}}]}),
        json!({"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":0}}),
    ],json!({"message":"failed","code":500}),false).await;
    assert_eq!(error.status_code(), Some(500));
    assert!(error.is_retryable());
}

#[tokio::test]
async fn content_tools_and_annotations_are_native_output_boundaries_in_every_choice() {
    for delta in [
        json!({"content":"hello"}),
        json!({"tool_calls":[{"index":0,"id":"call1","type":"function","function":{"name":"ping","arguments":"{}"}}]}),
        json!({"annotations":[{"type":"url_citation","url_citation":{"url":"https://example.test","title":"fixture","start_index":0,"end_index":1}}]}),
    ] {
        for first in [true, false] {
            let choices = if first {
                json!([{"delta":delta.clone()}])
            } else {
                json!([{"delta":{}},{"delta":delta.clone()}])
            };
            let error = failure(
                vec![json!({"choices":choices})],
                json!({"message":"late failure","code":500}),
                false,
            )
            .await;
            assert!(
                matches!(error, ModelError::Other(ref message) if message=="late failure"),
                "expected late native error after output; first={first}; delta={delta}; actual={error:?}"
            );
            assert!(!error.is_retryable());
        }
    }
}

#[test]
#[allow(clippy::disallowed_methods)] // Bounded synthetic HTTP/runtime-lifetime fixture.
fn native_error_fixture_does_not_retain_an_exiting_test_runtime() {
    let first_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let server = first_runtime.block_on(fixture_server());
    let body = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n",
        "data: {\"error\":{\"message\":\"late failure\",\"code\":500}}\n\n"
    )
    .to_string();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let stop = std::sync::Mutex::new(Some(stop));
    let (exited, dropped) = std::sync::mpsc::sync_channel(1);
    let dropped = std::sync::Mutex::new(dropped);
    first_runtime.block_on(async {
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(sse_response(body.clone()))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(wiremock::matchers::header("x-fixture-stage", "second"))
            .respond_with(move |_: &wiremock::Request| {
                if let Some(stop) = stop.lock().unwrap().take() {
                    stop.send(()).unwrap();
                }
                dropped
                    .lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .expect("first runtime did not acknowledge destruction");
                sse_response(body.clone())
            })
            .with_priority(1)
            .expect(1)
            .mount(&server)
            .await;
        let error = model_error(&server, false, None).await;
        assert!(
            matches!(error,ModelError::Other(ref message) if message=="late failure"),
            "prime: {error:?}"
        );
        tokio::task::yield_now().await;
    });
    let (ready, started) = std::sync::mpsc::sync_channel(1);
    let (shutdown, teardown) = tokio::sync::oneshot::channel();
    let owner = std::thread::spawn(move || {
        first_runtime.block_on(async {
            ready.send(()).unwrap();
            tokio::select! { result=stopped => result.unwrap(), _=teardown=>{} }
        });
        drop(first_runtime);
        let _ = exited.send(());
    });
    started
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    let second_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let error = second_runtime.block_on(async {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            model_error(&server, false, Some("second")),
        )
        .await
    });
    let _ = shutdown.send(());
    owner.join().unwrap();
    let error = error.expect("second runtime request stalled");
    assert!(
        matches!(error,ModelError::Other(ref message) if message=="late failure"),
        "actual native error: {error:?}"
    );
    let requests = second_runtime.block_on(server.received_requests()).unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert_eq!(request.method, "POST");
        assert_eq!(request.url.path(), "/chat/completions");
        assert_eq!(
            request.body_json::<Value>().unwrap()["messages"][0]["content"],
            "synthetic prompt"
        );
    }
}

#[tokio::test]
async fn compatible_provider_early_errors_keep_the_legacy_other_error() {
    let error = failure(
        vec![],
        json!({"message":"compatible failure","code":500}),
        true,
    )
    .await;
    assert!(matches!(error, ModelError::Other(ref message) if message=="compatible failure"));
    assert!(!error.is_retryable());
}

#[tokio::test]
async fn public_compatible_parser_keeps_legacy_semantics_even_with_an_openai_label() {
    use adam_model::providers::openai_chat::parse_chat_stream;
    use adam_model::sse::SseEvent;
    use futures::StreamExt;
    let stream = parse_chat_stream(
        "openai.chat",
        futures::stream::iter([Ok(SseEvent {
            data: json!({"error":{"message":"compatible failure","code":500}}).to_string(),
            ..Default::default()
        })]),
        None,
    );
    let error = stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .find_map(Result::err)
        .unwrap();
    assert!(matches!(error, ModelError::Other(ref message) if message=="compatible failure"));
}

#[test]
fn ordinary_http_quota_and_conflict_inference_keeps_the_v18_message_independent_contract() {
    for (status, body, retry) in [
        (
            429,
            json!({"type":"error","error":{"code":"insufficient_quota"}}),
            false,
        ),
        (
            503,
            json!({"type":"response.failed","response":{"error":{"type":"insufficient_quota"}}}),
            false,
        ),
        (409, json!({"type":"error"}), true),
        (409, json!({"error":{}}), false),
        (429, json!({"error":{"code":"insufficient_quota"}}), true),
    ] {
        let error = adam_model::http::api_error("fixture", status, &body.to_string());
        assert_eq!(error.is_retryable(), retry, "{body}");
        let ModelError::ApiCall { data, .. } = error else {
            unreachable!()
        };
        assert_eq!(data, Some(body));
    }
}

#[test]
fn explicit_origin_retryability_overrides_status_and_raw_diagnostics() {
    for (status, retry, data) in [
        (429, false, None),
        (500, false, Some(json!({"type":"error","message":"failed"}))),
        (400, true, None),
        (
            429,
            true,
            Some(json!({"type":"error","code":"insufficient_quota"})),
        ),
    ] {
        let error = ModelError::ApiCall {
            provider: "fixture".into(),
            status,
            message: "fixture".into(),
            body: String::new(),
            data,
            retryable: Some(retry),
        };
        assert_eq!(error.is_retryable(), retry);
    }
}
