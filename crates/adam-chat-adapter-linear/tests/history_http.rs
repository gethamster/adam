use adam_chat_adapter::{ChatAdapter, FetchMessagesOptions};
use adam_chat_adapter_linear::{
    LinearAdapter, LinearAdapterConfig, LinearHistoryDirection, LinearHistoryOptions,
};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::body_partial_json};

fn adapter(server: &MockServer) -> LinearAdapter {
    LinearAdapter::new(LinearAdapterConfig {
        token: "token".into(),
        webhook_secret: "secret".into(),
        api_url: Some(server.uri()),
        user_name: "bot".into(),
    })
    .unwrap()
}
async fn response(server: &MockServer, operation: &str, data: Value) {
    Mock::given(body_partial_json(json!({"operationName":operation})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":data})))
        .mount(server)
        .await;
}

#[tokio::test]
async fn owned_comment_history_is_root_first_canonical_and_directional() {
    for forward in [true, false] {
        let server = MockServer::start().await;
        response(&server,"Comment",json!({"comment":{"id":"root","issueId":"ACTUAL","body":"root body","user":{"id":"user","name":"Alice"}}})).await;
        response(&server,"CommentChildren",json!({"comments":{"nodes":[{"id":"child","parentId":"root","body":"reply"}],"pageInfo":{"hasNextPage":true,"endCursor":"next"}}})).await;
        let result = adapter(&server)
            .fetch_history(
                "linear:actual:c:root",
                LinearHistoryOptions {
                    limit: Some(7),
                    cursor: Some("previous".into()),
                    direction: if forward {
                        LinearHistoryDirection::Forward
                    } else {
                        LinearHistoryDirection::Backward
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(
            result
                .messages
                .iter()
                .map(|message| message.text.as_str())
                .collect::<Vec<_>>(),
            ["root body", "reply"]
        );
        assert_eq!(result.messages[0].raw["issueId"], "ACTUAL");
        assert_eq!(result.messages[1].thread_id, "linear:ACTUAL:c:child");
        assert_eq!(result.next_cursor.as_deref(), Some("next"));
        let requests = server.received_requests().await.unwrap();
        let variables = &requests[1].body_json::<Value>().unwrap()["variables"];
        assert_eq!(variables[if forward { "first" } else { "last" }], 7);
        assert_eq!(
            variables[if forward { "after" } else { "before" }],
            "previous"
        );
    }
}

#[tokio::test]
async fn missing_or_empty_comment_owner_never_triggers_children() {
    for owner in [Value::Null, json!(""), json!("foreign")] {
        let server = MockServer::start().await;
        response(
            &server,
            "Comment",
            json!({"comment":{"id":"root","issueId":owner,"body":"private"}}),
        )
        .await;
        assert!(
            adapter(&server)
                .fetch_messages("linear:ours:c:root", FetchMessagesOptions::default())
                .await
                .unwrap_err()
                .to_string()
                .contains("Comment does not belong to this issue")
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn session_history_checks_issue_relation_and_pages_sorted_activities() {
    for with_comment_qualifier in [false, true] {
        for forward in [false, true] {
            let server = MockServer::start().await;
            response(
                &server,
                "AgentSession",
                json!({"agentSession":{"id":"session","issue":{"id":"OURS"},"comment":null}}),
            )
            .await;
            response(&server,"AgentActivities",json!({"agentSession":{"activities":{"nodes":[
                {"id":"second","sourceComment":{"id":"source"},"createdAt":"2026-10-22T01:00:01Z","content":{"type":"response","body":"answer"},"user":{"id":"bot"}},
                {"id":"first","createdAt":"2026-10-22T01:00:00Z","content":{"type":"prompt","body":"question"},"user":{"id":"human"}}
            ],"pageInfo":{"hasNextPage":true,"endCursor":"end","hasPreviousPage":true,"startCursor":"start"}}}})).await;
            let thread = if with_comment_qualifier {
                "linear:ours:c:qualifier:s:session"
            } else {
                "linear:ours:s:session"
            };
            let result = adapter(&server)
                .fetch_history(
                    thread,
                    LinearHistoryOptions {
                        limit: Some(3),
                        cursor: Some("cursor".into()),
                        direction: if forward {
                            LinearHistoryDirection::Forward
                        } else {
                            LinearHistoryDirection::Backward
                        },
                    },
                )
                .await
                .unwrap();
            assert_eq!(result.messages[0].id, "first");
            assert_eq!(result.messages[1].id, "source");
            assert_eq!(result.messages[0].thread_id, "linear:OURS:s:session");
            assert!(!result.messages[0].author.is_bot.is_true());
            assert!(result.messages[1].author.is_bot.is_true());
            assert_eq!(
                result.next_cursor.as_deref(),
                Some(if forward { "end" } else { "start" })
            );
            let requests = server.received_requests().await.unwrap();
            assert!(
                requests[0].body_json::<Value>().unwrap()["query"]
                    .as_str()
                    .unwrap()
                    .contains("issue { id }")
            );
            assert_eq!(
                requests[1].body_json::<Value>().unwrap()["variables"]
                    [if forward { "after" } else { "before" }],
                "cursor"
            );
        }
    }
}

#[tokio::test]
async fn session_root_and_replies_use_verified_issue_without_qualifier_authority() {
    let server = MockServer::start().await;
    response(&server,"AgentSession",json!({"agentSession":{"id":"session","issue":{"id":"ours"},"comment":{"id":"actual-root","body":"root"}}})).await;
    response(
        &server,
        "Comment",
        json!({"comment":{"id":"actual-root","issueId":"ours","body":"root"}}),
    )
    .await;
    response(
        &server,
        "CommentChildren",
        json!({"comments":{"nodes":[{"id":"reply","body":"answer"}],"pageInfo":{}}}),
    )
    .await;
    let result = adapter(&server)
        .fetch_messages(
            "linear:ours:c:unrelated-qualifier:s:session",
            FetchMessagesOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.messages.len(), 2);
    assert!(
        result
            .messages
            .iter()
            .all(|message| message.thread_id == "linear:ours:s:session")
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests[1].body_json::<Value>().unwrap()["variables"]["id"],
        "actual-root"
    );
    assert!(
        !requests[0].body_json::<Value>().unwrap()["query"]
            .as_str()
            .unwrap()
            .contains(" body ")
    );
}

#[tokio::test]
async fn session_missing_owner_has_no_requested_issue_fallback() {
    for relation in [
        Value::Null,
        json!({}),
        json!({"id":""}),
        json!({"id":"foreign"}),
    ] {
        let server = MockServer::start().await;
        response(
            &server,
            "AgentSession",
            json!({"agentSession":{"id":"session","issue":relation,"comment":null}}),
        )
        .await;
        assert!(
            adapter(&server)
                .fetch_messages("linear:ours:s:session", FetchMessagesOptions::default())
                .await
                .unwrap_err()
                .to_string()
                .contains("Agent session does not belong to this issue")
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn issue_history_uses_provider_issue_and_validates_pagination_before_http() {
    let server = MockServer::start().await;
    response(&server,"IssueComments",json!({"issue":{"id":"canonical","comments":{"nodes":[{"id":"one","body":"hello"}],"pageInfo":{}}}})).await;
    let adapter = adapter(&server);
    assert_eq!(
        adapter
            .fetch_messages("linear:ABC-1", FetchMessagesOptions::default())
            .await
            .unwrap()
            .messages[0]
            .thread_id,
        "linear:canonical:c:one"
    );
    for limit in [0, 251] {
        assert!(
            adapter
                .fetch_history(
                    "linear:ours",
                    LinearHistoryOptions {
                        limit: Some(limit),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn review_session_history_uses_the_provider_canonical_session_id() {
    let server = MockServer::start().await;
    response(
        &server,
        "AgentSession",
        json!({"agentSession":{"id":"CANONICAL","issue":{"id":"ours"},"comment":null}}),
    )
    .await;
    response(&server,"AgentActivities",json!({"agentSession":{"activities":{"nodes":[{"id":"activity","content":{"type":"prompt","body":"hello"}}],"pageInfo":{}}}})).await;
    let result = adapter(&server)
        .fetch_messages("linear:ours:s:canonical", FetchMessagesOptions::default())
        .await
        .unwrap();
    assert_eq!(result.messages[0].thread_id, "linear:ours:s:CANONICAL");
    assert_eq!(
        server.received_requests().await.unwrap()[1]
            .body_json::<Value>()
            .unwrap()["variables"]["id"],
        "CANONICAL"
    );
}
