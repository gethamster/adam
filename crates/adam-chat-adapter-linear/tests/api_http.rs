use adam_chat_adapter_linear::*;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_partial_json, header},
};

fn config(url: &str) -> LinearAdapterConfig {
    LinearAdapterConfig {
        token: "token".into(),
        webhook_secret: "secret".into(),
        api_url: Some(url.into()),
        user_name: "bot".into(),
    }
}

#[test]
fn typed_ids_support_all_forms_and_reject_path_injection() {
    assert_eq!(
        LinearThreadId::parse("linear:ENG-123:c:ROOT")
            .unwrap()
            .encode()
            .unwrap(),
        "linear:ENG-123:c:ROOT"
    );
    for value in [
        "linear:issue",
        "linear:issue:c:root",
        "linear:issue:s:session",
        "linear:issue:c:root:s:session",
    ] {
        let id = LinearThreadId::parse(value).unwrap();
        assert_eq!(id.encode().unwrap(), value);
        assert_eq!(id.channel_id(), "linear:issue");
    }
    for value in [
        "other:issue",
        "linear:",
        "linear:../foreign",
        "linear:issue:c:",
        "linear:issue:s:",
        "linear:issue:c:root:extra",
    ] {
        assert!(LinearThreadId::parse(value).is_err());
    }
    for url in [
        "http://public.example/graphql",
        "https://user:pass@example.test/graphql",
        "https://example.test/graphql?secret=x",
        "https://example.test/graphql#fragment",
        "file:///tmp/provider",
    ] {
        assert!(LinearAdapter::new(config(url)).is_err());
    }
    let mut invalid = config("https://example.test/graphql");
    invalid.token = "bad\nheader".into();
    assert!(LinearAdapter::new(invalid).is_err());
}

#[tokio::test]
async fn required_native_operations_and_serialization_use_real_provider_payloads() {
    let server = MockServer::start().await;
    for (operation, data) in [
        (
            "IssueThread",
            json!({"issue":{"id":"issue","identifier":"ENG-1","title":"hello"}}),
        ),
        (
            "CommentCreate",
            json!({"commentCreate":{"success":true,"comment":{"id":"created"}}}),
        ),
        (
            "AgentActivityCreate",
            json!({"agentActivityCreate":{"success":true,"agentActivity":{"id":"activity"}}}),
        ),
        (
            "Comment",
            json!({"comment":{"id":"target","issueId":"issue","body":"hello","createdAt":"2026-10-22T01:00:00Z","user":{"id":"user","name":"Alice"}}}),
        ),
    ] {
        Mock::given(body_partial_json(json!({"operationName":operation})))
            .and(header("authorization", "token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":data})))
            .mount(&server)
            .await;
    }
    let adapter = LinearAdapter::new(config(&server.uri())).unwrap();
    assert_eq!(adapter.user_name(), "bot");
    assert_eq!(adapter.name(), "linear");
    let thread = adapter.fetch_thread("linear:issue").await.unwrap();
    assert_eq!(thread.metadata["issue"]["title"], "hello");
    let posted = adapter
        .post_message(
            "linear:issue:c:root",
            AdapterPostableMessage::markdown("reply"),
        )
        .await
        .unwrap();
    assert_eq!(posted.id, "created");
    assert_eq!(
        adapter
            .post_message(
                "linear:issue:s:session",
                AdapterPostableMessage::markdown("response")
            )
            .await
            .unwrap()
            .id,
        "activity"
    );
    let message = adapter
        .fetch_message("linear:issue", "target")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.text, "hello");
    assert_eq!(message.author.full_name, "Alice");
    let parts = adapter.decode_thread_id("linear:issue:c:root:s:session");
    assert_eq!(
        adapter.encode_thread_id(&parts),
        "linear:issue:c:root:s:session"
    );
    assert_eq!(adapter.channel_id_from_thread_id("bad"), "");
    assert_eq!(
        adapter
            .parse_message(
                &json!({"threadId":"linear:issue","comment":{"id":"message","body":"body"}})
            )
            .unwrap()
            .text,
        "body"
    );
    assert!(adapter.parse_message(&json!({})).is_err());
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests[1].body_json::<Value>().unwrap()["variables"]["input"]["parentId"],
        "root"
    );
    assert_eq!(
        requests[2].body_json::<Value>().unwrap()["variables"]["input"]["agentSessionId"],
        "session"
    );
}

#[tokio::test]
async fn transport_rejects_redirects_oversized_malformed_and_failed_operations_without_leaks() {
    for (status, body, expected) in [
        (302, json!({"secret":"token"}), "status 302"),
        (403, json!({"secret":"token"}), "status 403"),
        (429, json!({}), "rate limit"),
        (200, json!({"data":{}}), "response is invalid"),
    ] {
        let server = MockServer::start().await;
        Mock::given(body_partial_json(json!({"operationName":"CommentCreate"})))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("location", "http://foreign.example/steal")
                    .set_body_json(body),
            )
            .mount(&server)
            .await;
        let error = LinearAdapter::new(config(&server.uri()))
            .unwrap()
            .post_message("linear:issue", AdapterPostableMessage::markdown("hello"))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected));
        assert!(!error.contains("token"));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
    for body in ["not json".into(), "x".repeat(4 * 1024 * 1024 + 1)] {
        let server = MockServer::start().await;
        Mock::given(body_partial_json(json!({"operationName":"CommentCreate"})))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&server)
            .await;
        assert!(
            LinearAdapter::new(config(&server.uri()))
                .unwrap()
                .post_message("linear:issue", AdapterPostableMessage::markdown("hello"))
                .await
                .unwrap_err()
                .to_string()
                .contains("response is invalid")
        );
    }
}

#[tokio::test]
async fn http_400_typed_missing_entity_is_classified_without_a_mutation() {
    let server = MockServer::start().await;
    Mock::given(body_partial_json(json!({"operationName":"Comment"}))).respond_with(ResponseTemplate::new(400).set_body_json(json!({"errors":[{"message":"Entity not found private","extensions":{"type":"invalid input"}}]}))).mount(&server).await;
    let error = LinearAdapter::new(config(&server.uri()))
        .unwrap()
        .delete_message("linear:issue", "target")
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(error, "Comment does not belong to this thread");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
