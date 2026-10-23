use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter, FetchMessagesOptions};
use adam_chat_adapter_linear::{LinearAdapter, LinearAdapterConfig};
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_partial_json, method, path},
};

async fn adapter(server: &MockServer) -> LinearAdapter {
    LinearAdapter::new(LinearAdapterConfig {
        token: "loopback-token".into(),
        webhook_secret: "loopback-secret".into(),
        api_url: Some(format!("{}/graphql", server.uri())),
        user_name: "bot".into(),
    })
    .unwrap()
}

async fn graphql(server: &MockServer, operation: &str, data: Value) {
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .and(body_partial_json(json!({"operationName": operation})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": data})))
        .mount(server)
        .await;
}

#[tokio::test]
async fn foreign_root_history_stops_before_children_or_private_content() {
    let server = MockServer::start().await;
    graphql(
        &server,
        "Comment",
        json!({"comment":{"id":"root", "issueId":"foreign", "body":"private"}}),
    )
    .await;
    graphql(
        &server,
        "CommentChildren",
        json!({"comments":{"nodes":[],"pageInfo":{}}}),
    )
    .await;
    let error = adapter(&server)
        .await
        .fetch_messages("linear:ours:c:root", FetchMessagesOptions::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Comment does not belong to this issue")
    );
    assert!(!error.to_string().contains("private"));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn foreign_session_stops_before_comment_and_activity_reads() {
    let server = MockServer::start().await;
    graphql(&server, "AgentSession", json!({"agentSession":{"id":"session", "issue":{"id":"foreign"},"comment":{"id":"secret-root","body":"private"}}})).await;
    let error = adapter(&server)
        .await
        .fetch_messages(
            "linear:ours:c:root:s:session",
            FetchMessagesOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Agent session does not belong to this issue")
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn all_public_mutations_prove_comment_scope_before_effects() {
    let mut failures = Vec::new();
    for operation in ["edit", "delete", "reaction"] {
        let server = MockServer::start().await;
        graphql(
            &server,
            "Comment",
            json!({"comment":{"id":"target","issueId":"foreign","body":"private"}}),
        )
        .await;
        graphql(
            &server,
            "CommentUpdate",
            json!({"commentUpdate":{"success":true,"comment":{"id":"target"}}}),
        )
        .await;
        graphql(
            &server,
            "CommentDelete",
            json!({"commentDelete":{"success":true}}),
        )
        .await;
        graphql(
            &server,
            "ReactionCreate",
            json!({"reactionCreate":{"success":true}}),
        )
        .await;
        let adapter = adapter(&server).await;
        let result = match operation {
            "edit" => adapter
                .edit_message(
                    "linear:ours",
                    "target",
                    AdapterPostableMessage::markdown("changed"),
                )
                .await
                .map(|_| ()),
            "delete" => adapter.delete_message("linear:ours", "target").await,
            _ => adapter.add_reaction("linear:ours", "target", "👍").await,
        };
        let requests = server.received_requests().await.unwrap();
        let operations: Vec<_> = requests
            .iter()
            .map(|request| request.body_json::<Value>().unwrap()["operationName"].clone())
            .collect();
        println!(
            "{operation}: actual HTTP operations {operations:?}; rejected={}",
            result.is_err()
        );
        if !result.is_err_and(|error| {
            error
                .to_string()
                .contains("Comment does not belong to this thread")
        }) || operations != [json!("Comment")]
        {
            failures.push(operation);
        }
    }
    assert!(failures.is_empty(), "unguarded mutations: {failures:?}");
}
