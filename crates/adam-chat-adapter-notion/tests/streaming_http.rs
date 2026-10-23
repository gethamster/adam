use adam_chat_adapter::{ChatTextStreamer, ResolvedTextStreamOptions};
use adam_chat_adapter_notion::{NotionAdapter, NotionAdapterConfig};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

#[tokio::test]
async fn own_created_stream_updates_without_public_ownership_reads() {
    let server = MockServer::start().await;
    let page = "11111111-1111-1111-1111-111111111111";
    let comment = "33333333-3333-3333-3333-333333333333";
    let discussion = "55555555-5555-5555-5555-555555555555";
    let raw = json!({"id":comment,"discussion_id":discussion});
    Mock::given(method("POST"))
        .and(path("/comments"))
        .respond_with(ResponseTemplate::new(200).set_body_json(raw.clone()))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(path(format!("/comments/{comment}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(raw))
        .mount(&server)
        .await;
    let adapter = NotionAdapter::new(NotionAdapterConfig {
        token: "loopback-token".into(),
        verification_token: "secret".into(),
        api_url: Some(server.uri()),
        user_name: "bot".into(),
    })
    .unwrap();
    let chunks = futures::stream::iter([Ok("hello".into()), Ok(" world".into())]);
    let result = adapter
        .stream_text(
            &format!("notion:{page}"),
            Box::pin(chunks),
            ResolvedTextStreamOptions {
                update_interval_ms: 1,
                fallback_placeholder: Some(None),
            },
        )
        .await
        .unwrap();
    assert_eq!(result.thread_id, format!("notion:{page}:{discussion}"));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].body_json::<serde_json::Value>().unwrap()["markdown"],
        "hello world"
    );
    assert!(requests.iter().all(|request| request.method != "GET"));
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "Actual HTTP streaming regression requires elapsed time outside durable workflow execution"
)]
async fn timed_stream_flushes_multiple_updates_and_failed_edits_never_retry() {
    for fail in [false, true] {
        let server = MockServer::start().await;
        let page = "11111111-1111-1111-1111-111111111111";
        let comment = "33333333-3333-3333-3333-333333333333";
        let discussion = "55555555-5555-5555-5555-555555555555";
        let raw = json!({"id":comment,"discussion_id":discussion});
        Mock::given(method("POST"))
            .and(path("/comments"))
            .respond_with(ResponseTemplate::new(200).set_body_json(raw.clone()))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(path(format!("/comments/{comment}")))
            .respond_with(if fail {
                ResponseTemplate::new(503)
            } else {
                ResponseTemplate::new(200).set_body_json(raw)
            })
            .mount(&server)
            .await;
        let adapter = NotionAdapter::new(NotionAdapterConfig {
            token: "token".into(),
            verification_token: "secret".into(),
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
                &format!("notion:{page}"),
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
                    .unwrap()["markdown"],
                "abc"
            );
        }
        assert!(requests.iter().all(|request| request.method != "GET"));
    }
}
