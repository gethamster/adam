use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter};
use adam_chat_adapter_notion::{NotionAdapter, NotionAdapterConfig};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const PAGE: &str = "11111111-1111-1111-1111-111111111111";
const FOREIGN: &str = "22222222-2222-2222-2222-222222222222";
const COMMENT: &str = "33333333-3333-3333-3333-333333333333";
const BLOCK: &str = "44444444-4444-4444-4444-444444444444";

fn adapter(server: &MockServer) -> NotionAdapter {
    NotionAdapter::new(NotionAdapterConfig {
        token: "loopback-token".into(),
        verification_token: "loopback-secret".into(),
        api_url: Some(server.uri()),
        user_name: "bot".into(),
    })
    .unwrap()
}

#[tokio::test]
async fn public_edits_and_deletes_reject_foreign_page_before_writing() {
    let mut failures = Vec::new();
    for edit in [true, false] {
        let server = MockServer::start().await;
        Mock::given(method("GET")).and(path(format!("/comments/{COMMENT}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":COMMENT,"parent":{"type":"page_id","page_id":FOREIGN},"rich_text":[{"plain_text":"private"}]})))
            .mount(&server).await;
        let adapter = adapter(&server);
        let thread = format!("notion:{PAGE}");
        let result = if edit {
            adapter
                .edit_message(
                    &thread,
                    COMMENT,
                    AdapterPostableMessage::markdown("changed"),
                )
                .await
                .map(|_| ())
        } else {
            adapter.delete_message(&thread, COMMENT).await
        };
        let methods: Vec<_> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|request| request.method.to_string())
            .collect();
        println!("edit={edit}: actual HTTP methods {methods:?}");
        let error = result.unwrap_err().to_string();
        if !error.contains("Comment does not belong to this thread") || methods != ["GET"] {
            failures.push(edit);
        }
        assert!(!error.contains("private"));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
    assert!(failures.is_empty(), "unguarded edit/delete: {failures:?}");
}

#[tokio::test]
async fn mutation_uses_fresh_block_ancestry_even_after_a_cached_resolution() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    Mock::given(method("GET"))
        .and(path(format!("/blocks/{BLOCK}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"parent":{"type":"page_id","page_id":PAGE}})),
        )
        .mount(&server)
        .await;
    assert_eq!(adapter.resolve_block_page_id(BLOCK).await.unwrap(), PAGE);
    server.reset().await;
    Mock::given(method("GET"))
        .and(path(format!("/comments/{COMMENT}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id":COMMENT,"parent":{"type":"block_id","block_id":BLOCK}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/blocks/{BLOCK}")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"parent":{"type":"page_id","page_id":FOREIGN}})),
        )
        .mount(&server)
        .await;
    let error = adapter
        .delete_message(&format!("notion:{PAGE}"), COMMENT)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Comment does not belong to this thread")
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|request| request.method == "GET"));
}
