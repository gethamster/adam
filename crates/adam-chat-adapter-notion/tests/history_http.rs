use adam_chat_adapter_notion::*;
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path, query_param},
};

const PAGE: &str = "11111111-1111-1111-1111-111111111111";
const COMMENT: &str = "33333333-3333-3333-3333-333333333333";
const DISCUSSION: &str = "55555555-5555-5555-5555-555555555555";
fn adapter(server: &MockServer) -> NotionAdapter {
    NotionAdapter::new(NotionAdapterConfig {
        token: "token".into(),
        verification_token: "secret".into(),
        api_url: Some(server.uri()),
        user_name: "bot".into(),
    })
    .unwrap()
}

#[tokio::test]
async fn history_pages_forward_and_backward_and_filters_discussion() {
    for forward in [true, false] {
        let server = MockServer::start().await;
        Mock::given(method("GET")).and(path("/comments")).and(query_param("block_id",PAGE)).and(query_param("start_cursor","start"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"results":[{"id":COMMENT,"discussion_id":DISCUSSION,"rich_text":[{"plain_text":"first"}]},{"id":COMMENT,"discussion_id":PAGE,"rich_text":[{"plain_text":"unrelated discussion"}]}],"has_more":true,"next_cursor":"next"}))).mount(&server).await;
        Mock::given(method("GET")).and(path("/comments")).and(query_param("start_cursor","next"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"results":[{"id":COMMENT,"discussion_id":DISCUSSION,"rich_text":[{"plain_text":"last"}]}],"has_more":false,"next_cursor":null}))).mount(&server).await;
        let result = adapter(&server)
            .fetch_history(
                &format!("notion:{PAGE}:{DISCUSSION}"),
                NotionHistoryOptions {
                    limit: Some(1),
                    cursor: Some("start".into()),
                    direction: if forward {
                        NotionHistoryDirection::Forward
                    } else {
                        NotionHistoryDirection::Backward
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(result.messages.len(), 1);
        assert_eq!(
            result.messages[0].text,
            if forward { "first" } else { "last" }
        );
        assert_eq!(
            result.next_cursor.as_deref(),
            if forward { Some("next") } else { None }
        );
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            if forward { 1 } else { 2 }
        );
    }
}

#[tokio::test]
async fn backward_history_is_bounded_and_invalid_pagination_makes_no_requests() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    for limit in [0, 101] {
        assert!(
            adapter
                .fetch_history(
                    &format!("notion:{PAGE}"),
                    NotionHistoryOptions {
                        limit: Some(limit),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    Mock::given(method("GET"))
        .and(path("/comments"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"results":[],"has_more":true,"next_cursor":"continued"})),
        )
        .mount(&server)
        .await;
    let result = adapter
        .fetch_messages(&format!("notion:{PAGE}"), FetchMessagesOptions::default())
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 20);
    assert_eq!(result.next_cursor.as_deref(), Some("continued"));
}

#[tokio::test]
async fn single_message_read_proves_page_ownership_before_returning_content() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path(format!("/comments/{COMMENT}"))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":COMMENT,"parent":{"type":"page_id","page_id":PAGE},"rich_text":[{"plain_text":"hello"}]}))).mount(&server).await;
    let adapter = adapter(&server);
    assert_eq!(
        adapter
            .fetch_message(&format!("notion:{PAGE}"), COMMENT)
            .await
            .unwrap()
            .unwrap()
            .text,
        "hello"
    );
    assert!(
        adapter
            .fetch_message(&format!("notion:{DISCUSSION}"), COMMENT)
            .await
            .unwrap_err()
            .to_string()
            .contains("Comment does not belong to this thread")
    );
}

#[tokio::test]
async fn review_whole_block_history_checks_current_page_before_listing_comments() {
    for owned in [false, true] {
        let server = MockServer::start().await;
        let block = "44444444-4444-4444-4444-444444444444";
        Mock::given(method("GET"))
            .and(path(format!("/blocks/{block}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"parent":{"type":"page_id","page_id":if owned {PAGE} else {DISCUSSION}}}),
            ))
            .mount(&server)
            .await;
        Mock::given(method("GET")).and(path("/comments")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"results":[{"id":COMMENT,"rich_text":[{"plain_text":"private"}]}],"has_more":false}))).mount(&server).await;
        let result = adapter(&server)
            .fetch_messages(
                &format!("notion:{PAGE}:block:{block}"),
                FetchMessagesOptions::default(),
            )
            .await;
        let requests = server.received_requests().await.unwrap();
        println!(
            "whole-block actual request paths: {:?}",
            requests
                .iter()
                .map(|request| request.url.path())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            result.is_ok(),
            owned,
            "only the current owning page may list whole-block history"
        );
        assert_eq!(requests.len(), if owned { 2 } else { 1 });
        assert_eq!(requests[0].url.path(), format!("/blocks/{block}"));
    }
}
