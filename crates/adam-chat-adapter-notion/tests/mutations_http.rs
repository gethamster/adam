use adam_chat_adapter::{AdapterPostableMessage, ChatAdapter};
use adam_chat_adapter::{Chat, ChatConfig, Concurrency, MemoryState, StateAdapter};
use adam_chat_adapter_notion::{NotionAdapter, NotionAdapterConfig};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const PAGE: &str = "11111111-1111-1111-1111-111111111111";
const FOREIGN: &str = "22222222-2222-2222-2222-222222222222";
const COMMENT: &str = "33333333-3333-3333-3333-333333333333";
const BLOCK: &str = "44444444-4444-4444-4444-444444444444";
const DISCUSSION: &str = "55555555-5555-5555-5555-555555555555";
const PARENT: &str = "66666666-6666-6666-6666-666666666666";

fn adapter(server: &MockServer) -> NotionAdapter {
    NotionAdapter::new(NotionAdapterConfig {
        token: "token".into(),
        verification_token: "secret".into(),
        api_url: Some(server.uri()),
        user_name: "bot".into(),
    })
    .unwrap()
}
async fn response(server: &MockServer, verb: &str, endpoint: String, status: u16, body: Value) {
    Mock::given(method(verb))
        .and(path(endpoint))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .mount(server)
        .await;
}
async fn mutate(adapter: &NotionAdapter, edit: bool, thread: &str, id: &str) -> Result<(), String> {
    if edit {
        adapter
            .edit_message(thread, id, AdapterPostableMessage::markdown("changed"))
            .await
            .map(|_| ())
    } else {
        adapter.delete_message(thread, id).await
    }
    .map_err(|error| error.to_string())
}

#[tokio::test]
async fn discussion_and_exact_direct_block_fences_short_circuit_ancestry() {
    for edit in [true, false] {
        for (qualifier, parent, discussion, allowed) in [
            (
                format!(":{DISCUSSION}"),
                json!({"type":"page_id","page_id":PAGE}),
                DISCUSSION,
                true,
            ),
            (
                format!(":{DISCUSSION}"),
                json!({"type":"block_id","block_id":BLOCK}),
                FOREIGN,
                false,
            ),
            (
                format!(":block:{BLOCK}"),
                json!({"type":"block_id","block_id":PARENT}),
                DISCUSSION,
                false,
            ),
            (
                format!(":block:{BLOCK}"),
                json!({"type":"page_id","page_id":PAGE}),
                DISCUSSION,
                false,
            ),
            (
                String::new(),
                json!({"type":"page_id","page_id":PAGE}),
                DISCUSSION,
                true,
            ),
        ] {
            let server = MockServer::start().await;
            response(
                &server,
                "GET",
                format!("/comments/{COMMENT}"),
                200,
                json!({"id":COMMENT,"parent":parent,"discussion_id":discussion}),
            )
            .await;
            response(
                &server,
                if edit { "PATCH" } else { "DELETE" },
                format!("/comments/{COMMENT}"),
                200,
                json!({"id":COMMENT}),
            )
            .await;
            let result = mutate(
                &adapter(&server),
                edit,
                &format!("notion:{PAGE}{qualifier}"),
                COMMENT,
            )
            .await;
            assert_eq!(
                result.is_ok(),
                allowed,
                "edit={edit} {qualifier}: {result:?}"
            );
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                if allowed { 2 } else { 1 }
            );
        }
    }
}

#[tokio::test]
async fn valid_nested_whole_block_walks_current_ancestry_then_writes() {
    for edit in [true, false] {
        let server = MockServer::start().await;
        response(&server,"GET",format!("/comments/{COMMENT}"),200,json!({"id":COMMENT,"parent":{"type":"block_id","block_id":BLOCK},"discussion_id":DISCUSSION})).await;
        response(
            &server,
            "GET",
            format!("/blocks/{BLOCK}"),
            200,
            json!({"parent":{"type":"block_id","block_id":PARENT}}),
        )
        .await;
        response(
            &server,
            "GET",
            format!("/blocks/{PARENT}"),
            200,
            json!({"parent":{"type":"page_id","page_id":PAGE.replace('-',"")}}),
        )
        .await;
        response(
            &server,
            if edit { "PATCH" } else { "DELETE" },
            format!("/comments/{COMMENT}"),
            200,
            json!({"id":COMMENT}),
        )
        .await;
        let adapter = adapter(&server);
        mutate(
            &adapter,
            edit,
            &format!("notion:{PAGE}:block:{BLOCK}"),
            COMMENT,
        )
        .await
        .unwrap();
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[3].method, if edit { "PATCH" } else { "DELETE" });
        assert_eq!(adapter.resolve_block_page_id(BLOCK).await.unwrap(), PAGE);
        assert_eq!(adapter.resolve_block_page_id(PARENT).await.unwrap(), PAGE);
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            4,
            "successful walk repairs both caches"
        );
    }
}

#[tokio::test]
async fn initial_and_intermediate_cache_entries_never_authorize_a_mutation() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    response(
        &server,
        "GET",
        format!("/blocks/{BLOCK}"),
        200,
        json!({"parent":{"type":"block_id","block_id":PARENT}}),
    )
    .await;
    response(
        &server,
        "GET",
        format!("/blocks/{PARENT}"),
        200,
        json!({"parent":{"type":"page_id","page_id":PAGE}}),
    )
    .await;
    assert_eq!(adapter.resolve_block_page_id(BLOCK).await.unwrap(), PAGE);
    server.reset().await;
    response(
        &server,
        "GET",
        format!("/comments/{COMMENT}"),
        200,
        json!({"id":COMMENT,"parent":{"type":"block_id","block_id":BLOCK}}),
    )
    .await;
    response(
        &server,
        "GET",
        format!("/blocks/{BLOCK}"),
        200,
        json!({"parent":{"type":"block_id","block_id":PARENT}}),
    )
    .await;
    response(
        &server,
        "GET",
        format!("/blocks/{PARENT}"),
        200,
        json!({"parent":{"type":"page_id","page_id":FOREIGN}}),
    )
    .await;
    assert!(
        mutate(&adapter, true, &format!("notion:{PAGE}"), COMMENT)
            .await
            .unwrap_err()
            .contains("Comment does not belong to this thread")
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    assert_eq!(adapter.resolve_block_page_id(BLOCK).await.unwrap(), FOREIGN);
    assert_eq!(
        adapter.resolve_block_page_id(PARENT).await.unwrap(),
        FOREIGN
    );
}

#[tokio::test]
async fn invalid_ids_make_no_requests_and_missing_targets_have_generic_errors() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    for id in ["../pages/other", "not-a-uuid", ""] {
        assert!(
            mutate(&adapter, true, &format!("notion:{PAGE}"), id)
                .await
                .is_err()
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    response(
        &server,
        "GET",
        format!("/comments/{COMMENT}"),
        404,
        json!({"message":"private"}),
    )
    .await;
    assert_eq!(
        mutate(&adapter, false, &format!("notion:{PAGE}"), COMMENT)
            .await
            .unwrap_err(),
        "Comment does not belong to this thread"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn lookup_errors_and_post_proof_write_404_remain_distinct() {
    for (status, expected) in [
        (403, "status 403"),
        (429, "rate limit"),
        (404, "Comment does not belong"),
    ] {
        let server = MockServer::start().await;
        response(
            &server,
            "GET",
            format!("/comments/{COMMENT}"),
            200,
            json!({"id":COMMENT,"parent":{"type":"block_id","block_id":BLOCK}}),
        )
        .await;
        response(
            &server,
            "GET",
            format!("/blocks/{BLOCK}"),
            status,
            json!({"message":"secret"}),
        )
        .await;
        let error = mutate(&adapter(&server), true, &format!("notion:{PAGE}"), COMMENT)
            .await
            .unwrap_err();
        assert!(error.contains(expected));
        assert!(!error.contains("secret"));
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
    for edit in [true, false] {
        let server = MockServer::start().await;
        response(
            &server,
            "GET",
            format!("/comments/{COMMENT}"),
            200,
            json!({"id":COMMENT,"parent":{"type":"page_id","page_id":PAGE}}),
        )
        .await;
        response(
            &server,
            if edit { "PATCH" } else { "DELETE" },
            format!("/comments/{COMMENT}"),
            404,
            json!({}),
        )
        .await;
        assert!(
            mutate(&adapter(&server), edit, &format!("notion:{PAGE}"), COMMENT)
                .await
                .unwrap_err()
                .contains("created by this Notion connection")
        );
    }
}

#[tokio::test]
async fn cycles_unknown_parents_and_depth_limit_fail_closed() {
    for parent in [
        json!({"type":"workspace","workspace":true}),
        json!({"type":"block_id","block_id":BLOCK}),
        json!({"type":"block_id","block_id":"malformed"}),
    ] {
        let server = MockServer::start().await;
        response(
            &server,
            "GET",
            format!("/comments/{COMMENT}"),
            200,
            json!({"id":COMMENT,"parent":{"type":"block_id","block_id":BLOCK}}),
        )
        .await;
        response(
            &server,
            "GET",
            format!("/blocks/{BLOCK}"),
            200,
            json!({"parent":parent}),
        )
        .await;
        assert!(
            mutate(&adapter(&server), false, &format!("notion:{PAGE}"), COMMENT)
                .await
                .is_err()
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
    let server = MockServer::start().await;
    response(
        &server,
        "GET",
        format!("/comments/{COMMENT}"),
        200,
        json!({"id":COMMENT,"parent":{"type":"block_id","block_id":format!("{:032x}",1)}}),
    )
    .await;
    for id in 1..=20 {
        let block = adam_chat_adapter_notion::normalize_uuid(&format!("{id:032x}")).unwrap();
        response(
            &server,
            "GET",
            format!("/blocks/{block}"),
            200,
            json!({"parent":{"type":"block_id","block_id":format!("{:032x}",id+1)}}),
        )
        .await;
    }
    assert!(
        mutate(&adapter(&server), false, &format!("notion:{PAGE}"), COMMENT)
            .await
            .is_err()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 21);
}

#[tokio::test]
async fn compact_uppercase_provider_ids_normalize_before_comparison() {
    let server = MockServer::start().await;
    response(&server,"GET",format!("/comments/{COMMENT}"),200,json!({"id":COMMENT.replace('-',""),"parent":{"type":"page_id","page_id":PAGE.replace('-',"").to_uppercase()},"discussion_id":DISCUSSION.replace('-',"").to_uppercase()})).await;
    response(
        &server,
        "PATCH",
        format!("/comments/{COMMENT}"),
        200,
        json!({"id":COMMENT}),
    )
    .await;
    mutate(
        &adapter(&server),
        true,
        &format!(
            "notion:{}:{}",
            PAGE.replace('-', ""),
            DISCUSSION.replace('-', "")
        ),
        &COMMENT.replace('-', ""),
    )
    .await
    .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn persisted_initial_and_intermediate_cache_entries_are_bypassed_and_repaired() {
    let server = MockServer::start().await;
    let adapter = Arc::new(adapter(&server));
    let state = Arc::new(MemoryState::new());
    let chat = Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters: BTreeMap::from([("notion".into(), adapter.clone() as Arc<dyn ChatAdapter>)]),
        state: state.clone(),
        concurrency: Concurrency::Concurrent,
    });
    adapter.initialize(chat.clone()).await.unwrap();
    let context = Sha256::digest(format!("{}/\0token", server.uri()).as_bytes());
    let key = |block: &str| format!("notion:block-page:{context:x}:{block}");
    for block in [BLOCK, PARENT] {
        state.set(&key(block), json!(PAGE)).await.unwrap();
    }
    assert_eq!(adapter.resolve_block_page_id(BLOCK).await.unwrap(), PAGE);
    assert!(server.received_requests().await.unwrap().is_empty());
    response(
        &server,
        "GET",
        format!("/comments/{COMMENT}"),
        200,
        json!({"id":COMMENT,"parent":{"type":"block_id","block_id":BLOCK}}),
    )
    .await;
    response(
        &server,
        "GET",
        format!("/blocks/{BLOCK}"),
        200,
        json!({"parent":{"type":"block_id","block_id":PARENT}}),
    )
    .await;
    response(
        &server,
        "GET",
        format!("/blocks/{PARENT}"),
        200,
        json!({"parent":{"type":"page_id","page_id":FOREIGN}}),
    )
    .await;
    assert!(
        mutate(&adapter, true, &format!("notion:{PAGE}"), COMMENT)
            .await
            .is_err()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    for block in [BLOCK, PARENT] {
        assert_eq!(state.get(&key(block)).await.unwrap(), Some(json!(FOREIGN)));
    }
}
