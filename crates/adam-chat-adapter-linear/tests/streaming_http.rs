use adam_chat_adapter::{ChatTextStreamer, ResolvedTextStreamOptions};
use adam_chat_adapter_linear::{LinearAdapter, LinearAdapterConfig};
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::body_partial_json};

#[tokio::test]
async fn own_created_stream_uses_private_updates_without_comment_lookups() {
    let server = MockServer::start().await;
    Mock::given(body_partial_json(json!({"operationName":"CommentCreate"})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"commentCreate":{"comment":{"id":"own"}}}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(body_partial_json(json!({"operationName":"CommentUpdate"})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"commentUpdate":{"comment":{"id":"own"}}}})),
        )
        .mount(&server)
        .await;
    let adapter = LinearAdapter::new(LinearAdapterConfig {
        token: "loopback-token".into(),
        webhook_secret: "secret".into(),
        api_url: Some(server.uri()),
        user_name: "bot".into(),
    })
    .unwrap();
    let chunks = futures::stream::iter([Ok("hello".into()), Ok(" world".into())]);
    adapter
        .stream_text(
            "linear:ours",
            Box::pin(chunks),
            ResolvedTextStreamOptions {
                update_interval_ms: 1,
                fallback_placeholder: Some(None),
            },
        )
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].body_json::<serde_json::Value>().unwrap()["variables"]["input"]["body"],
        "hello world"
    );
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "Actual HTTP streaming regression requires elapsed time outside durable workflow execution"
)]
async fn timed_stream_flushes_multiple_updates_and_errors_are_terminal() {
    for fail in [false, true] {
        let server = MockServer::start().await;
        Mock::given(body_partial_json(json!({"operationName":"CommentCreate"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data":{"commentCreate":{"comment":{"id":"own"}}}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(body_partial_json(json!({"operationName":"CommentUpdate"})))
            .respond_with(if fail {
                ResponseTemplate::new(503)
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({"data":{"commentUpdate":{"comment":{"id":"own"}}}}))
            })
            .mount(&server)
            .await;
        let adapter = LinearAdapter::new(LinearAdapterConfig {
            token: "token".into(),
            webhook_secret: "secret".into(),
            api_url: Some(server.uri()),
            user_name: "bot".into(),
        })
        .unwrap();
        let chunks = futures::stream::unfold(0, |step| async move {
            if step == 3 {
                None
            } else {
                if step > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                Some((Ok(["a", "b", "c"][step].into()), step + 1))
            }
        });
        let result = adapter
            .stream_text(
                "linear:ours",
                Box::pin(chunks),
                ResolvedTextStreamOptions {
                    update_interval_ms: 1,
                    fallback_placeholder: Some(None),
                },
            )
            .await;
        let requests = server.received_requests().await.unwrap();
        if fail {
            assert!(result.is_err());
            assert_eq!(requests.len(), 2);
        } else {
            assert!(result.is_ok());
            assert!(requests.len() >= 3);
            assert_eq!(
                requests
                    .last()
                    .unwrap()
                    .body_json::<serde_json::Value>()
                    .unwrap()["variables"]["input"]["body"],
                "abc"
            );
        }
        assert!(requests.iter().all(|request| {
            ["CommentCreate", "CommentUpdate"].contains(
                &request.body_json::<serde_json::Value>().unwrap()["operationName"]
                    .as_str()
                    .unwrap(),
            )
        }));
    }
}

#[tokio::test]
async fn append_only_session_stream_buffers_and_publishes_once() {
    let server = MockServer::start().await;
    Mock::given(body_partial_json(json!({"operationName":"AgentActivityCreate","variables":{"input":{"content":{"body":"ab"}}}}))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":{"agentActivityCreate":{"agentActivity":{"id":"own"}}}}))).expect(1).mount(&server).await;
    let adapter = LinearAdapter::new(LinearAdapterConfig {
        token: "token".into(),
        webhook_secret: "secret".into(),
        api_url: Some(server.uri()),
        user_name: "bot".into(),
    })
    .unwrap();
    adapter
        .stream_text(
            "linear:ours:s:session",
            Box::pin(futures::stream::iter([Ok("a".into()), Ok("b".into())])),
            ResolvedTextStreamOptions {
                update_interval_ms: 1,
                fallback_placeholder: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
