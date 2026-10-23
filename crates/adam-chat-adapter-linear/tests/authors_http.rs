use adam_chat_adapter_linear::*;
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::body_partial_json};

#[tokio::test]
async fn lazy_author_lookup_happens_only_after_owner_validation_and_children_read() {
    for owned in [false, true] {
        let server = MockServer::start().await;
        for (operation, data) in [
            (
                "Comment",
                json!({"comment":{"id":"root","issueId":if owned {"ours"} else {"foreign"},"body":"body","user":{"id":"author"}}}),
            ),
            (
                "CommentChildren",
                json!({"comments":{"nodes":[],"pageInfo":{}}}),
            ),
            (
                "User",
                json!({"user":{"id":"author","displayName":"ada","name":"Ada Lovelace"}}),
            ),
        ] {
            Mock::given(body_partial_json(json!({"operationName":operation})))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":data})))
                .mount(&server)
                .await;
        }
        let adapter = LinearAdapter::new(LinearAdapterConfig {
            token: "token".into(),
            webhook_secret: "secret".into(),
            api_url: Some(server.uri()),
            user_name: "bot".into(),
        })
        .unwrap();
        let result = adapter
            .fetch_messages("linear:ours:c:root", FetchMessagesOptions::default())
            .await;
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), if owned { 3 } else { 1 });
        if owned {
            assert_eq!(result.unwrap().messages[0].author.full_name, "Ada Lovelace");
        } else {
            assert!(result.is_err());
        }
    }
}
