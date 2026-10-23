use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter};
use adam_chat_adapter_linear::{LinearAdapter, LinearAdapterConfig};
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
async fn mutate(
    adapter: &LinearAdapter,
    operation: &str,
    thread: &str,
    id: &str,
) -> Result<(), String> {
    match operation {
        "edit" => adapter
            .edit_message(thread, id, AdapterPostableMessage::markdown("changed"))
            .await
            .map(|_| ()),
        "delete" => adapter.delete_message(thread, id).await,
        _ => adapter.add_reaction(thread, id, "👍").await,
    }
    .map_err(|error| error.to_string())
}
async fn write_responses(server: &MockServer) {
    response(
        server,
        "CommentUpdate",
        json!({"commentUpdate":{"success":true,"comment":{"id":"target","body":"changed"}}}),
    )
    .await;
    response(
        server,
        "CommentDelete",
        json!({"commentDelete":{"success":true}}),
    )
    .await;
    response(
        server,
        "ReactionCreate",
        json!({"reactionCreate":{"success":true}}),
    )
    .await;
}

#[tokio::test]
async fn same_issue_root_and_direct_child_are_the_only_qualified_targets() {
    for operation in ["edit", "delete", "reaction"] {
        for (thread, target, parent, allowed) in [
            ("linear:ours", "target", None, true),
            ("linear:OURS:c:ROOT", "root", None, true),
            ("linear:ours:c:root", "target", Some("ROOT"), true),
            ("linear:ours:c:root", "target", Some("sibling"), false),
            ("linear:ours:c:root", "target", None, false),
        ] {
            let server = MockServer::start().await;
            response(
                &server,
                "Comment",
                json!({"comment":{"id":target,"issueId":"OuRs","parentId":parent}}),
            )
            .await;
            write_responses(&server).await;
            let result = mutate(&adapter(&server), operation, thread, target).await;
            assert_eq!(
                result.is_ok(),
                allowed,
                "{operation} {thread} {target}: {result:?}"
            );
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                if allowed { 2 } else { 1 }
            );
        }
    }
}

#[tokio::test]
async fn supported_issue_identifier_alias_resolves_before_mutation() {
    for operation in ["edit", "delete", "reaction"] {
        let server = MockServer::start().await;
        response(
            &server,
            "Comment",
            json!({"comment":{"id":"target","issueId":"actual-uuid"}}),
        )
        .await;
        response(&server, "Issue", json!({"issue":{"id":"ACTUAL-UUID"}})).await;
        write_responses(&server).await;
        mutate(&adapter(&server), operation, "linear:ENG2-123", "target")
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[1].body_json::<Value>().unwrap()["variables"]["id"],
            "ENG2-123"
        );
    }
}

#[tokio::test]
async fn unsupported_alias_and_missing_owner_never_resolve_or_mutate() {
    for issue in [json!("foreign"), json!(""), Value::Null] {
        let server = MockServer::start().await;
        response(
            &server,
            "Comment",
            json!({"comment":{"id":"target","issueId":issue}}),
        )
        .await;
        write_responses(&server).await;
        assert!(
            mutate(&adapter(&server), "delete", "linear:eng-1", "target")
                .await
                .unwrap_err()
                .contains("Comment does not belong to this thread")
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn only_typed_missing_entity_errors_become_generic_ownership_failures() {
    for (body, expected) in [
        (
            json!({"data":{"comment":null}}),
            "Comment does not belong to this thread",
        ),
        (
            json!({"errors":[{"message":"Entity not found: private-id","extensions":{"type":"invalid input"}}]}),
            "Comment does not belong to this thread",
        ),
        (
            json!({"errors":[{"message":"Could not find referenced private-id","extensions":{"type":"invalid input"}}]}),
            "Comment does not belong to this thread",
        ),
        (
            json!({"errors":[{"message":"Entity not found private-id","extensions":{"code":"INPUT_ERROR"}}]}),
            "Linear GraphQL operation failed",
        ),
        (
            json!({"errors":[{"message":"entity not found secret","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}),
            "Linear GraphQL operation failed",
        ),
        (
            json!({"errors":[{"message":"secret","extensions":{"code":"RATELIMITED"}}]}),
            "Linear API rate limit exceeded",
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(body_partial_json(json!({"operationName":"Comment"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        write_responses(&server).await;
        let error = mutate(&adapter(&server), "edit", "linear:ours", "target")
            .await
            .unwrap_err();
        assert_eq!(error, expected);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn session_edit_delete_are_append_only_but_reactions_still_validate_comment() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    for operation in ["edit", "delete"] {
        assert!(
            mutate(&adapter, operation, "linear:ours:s:session", "target")
                .await
                .unwrap_err()
                .contains("append-only")
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    response(
        &server,
        "Comment",
        json!({"comment":{"id":"target","issueId":"ours"}}),
    )
    .await;
    write_responses(&server).await;
    mutate(&adapter, "reaction", "linear:ours:s:session", "target")
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    server.reset().await;
    adapter
        .remove_reaction("linear:ours", "target", "👍")
        .await
        .unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn public_single_message_read_cannot_expose_foreign_content() {
    let server = MockServer::start().await;
    response(
        &server,
        "Comment",
        json!({"comment":{"id":"target","issueId":"foreign","body":"private"}}),
    )
    .await;
    let error = adapter(&server)
        .fetch_message("linear:ours", "target")
        .await
        .unwrap_err();
    assert!(!error.to_string().contains("private"));
    assert!(
        error
            .to_string()
            .contains("Comment does not belong to this thread")
    );
}
