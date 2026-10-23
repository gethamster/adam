use adam_chat_adapter_notion::*;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};

const PAGE: &str = "11111111-1111-1111-1111-111111111111";
const COMMENT: &str = "33333333-3333-3333-3333-333333333333";
const DISCUSSION: &str = "55555555-5555-5555-5555-555555555555";
fn config(url: &str) -> NotionAdapterConfig {
    NotionAdapterConfig {
        token: "token".into(),
        verification_token: "secret".into(),
        api_url: Some(url.into()),
        user_name: "bot".into(),
    }
}

#[test]
fn identifiers_and_destination_selection_are_canonical() {
    for id in [
        PAGE,
        PAGE.replace('-', "").as_str(),
        "11111111111111111111111111111111",
    ] {
        assert_eq!(normalize_uuid(id).unwrap(), PAGE);
    }
    for id in ["../other", "", &"é".repeat(16)] {
        assert!(normalize_uuid(id).is_err());
    }
    for id in [
        format!("notion:{PAGE}"),
        format!("notion:{PAGE}:{DISCUSSION}"),
        format!("notion:{PAGE}:block:{COMMENT}"),
    ] {
        let parsed = NotionThreadId::parse(&id).unwrap();
        assert_eq!(parsed.encode().unwrap(), id);
        assert_eq!(parsed.channel_id().unwrap(), format!("notion:{PAGE}"));
    }
    let parsed = NotionThreadId {
        page_id: PAGE.into(),
        discussion_id: Some(DISCUSSION.into()),
        block_id: Some(COMMENT.into()),
    };
    assert_eq!(
        parsed.encode().unwrap(),
        format!("notion:{PAGE}:{DISCUSSION}")
    );
    for id in [
        "other:bad",
        "notion:bad",
        "notion:bad:block:bad",
        "notion:bad:bad:bad:bad",
    ] {
        assert!(NotionThreadId::parse(id).is_err());
    }
    for url in [
        "http://public.example/v1/",
        "https://user:pass@example.test/",
        "https://example.test/?secret=x",
        "https://example.test/#secret",
        "file:///tmp/provider",
    ] {
        assert!(NotionAdapter::new(config(url)).is_err());
    }
}

#[tokio::test]
async fn native_posting_discussion_rekey_and_page_information_are_live_http_operations() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/comments"))
        .and(header("authorization", "Bearer token"))
        .and(header("notion-version", "2026-03-11"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id":COMMENT,"discussion_id":DISCUSSION})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/pages/{PAGE}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":PAGE})))
        .mount(&server)
        .await;
    let adapter = NotionAdapter::new(config(&server.uri())).unwrap();
    assert_eq!(adapter.name(), "notion");
    assert_eq!(adapter.user_name(), "bot");
    assert_eq!(
        adapter
            .fetch_thread(&format!("notion:{PAGE}"))
            .await
            .unwrap()
            .metadata["page"]["id"],
        PAGE
    );
    let posted = adapter
        .post_message(
            &format!("notion:{PAGE}"),
            AdapterPostableMessage::markdown("hello"),
        )
        .await
        .unwrap();
    assert_eq!(posted.thread_id, format!("notion:{PAGE}:{DISCUSSION}"));
    adapter
        .post_message(
            &format!("notion:{PAGE}:block:{COMMENT}"),
            AdapterPostableMessage::markdown("block"),
        )
        .await
        .unwrap();
    adapter
        .post_message(
            &format!("notion:{PAGE}:{DISCUSSION}"),
            AdapterPostableMessage::markdown("x".repeat(1901)),
        )
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 5);
    assert_eq!(
        requests[1].body_json::<Value>().unwrap()["parent"]["page_id"],
        PAGE
    );
    assert_eq!(
        requests[2].body_json::<Value>().unwrap()["parent"]["block_id"],
        COMMENT
    );
    assert_eq!(
        requests[4].body_json::<Value>().unwrap()["discussion_id"],
        DISCUSSION
    );
    let raw = json!({"pageId":PAGE,"comment":{"id":COMMENT,"discussion_id":DISCUSSION,"rich_text":[{"plain_text":"hello"}],"created_by":{"id":"user","name":"Alice"},"created_time":"2026-10-22T01:00:00Z"}});
    assert_eq!(
        adapter.parse_message(&raw).unwrap().author.full_name,
        "Alice"
    );
    assert!(adapter.parse_message(&json!({})).is_err());
    assert_eq!(
        adapter.encode_thread_id(&adapter.decode_thread_id(&posted.thread_id)),
        posted.thread_id
    );
    assert_eq!(adapter.channel_id_from_thread_id("bad"), "");
}

#[tokio::test]
async fn transport_does_not_follow_redirects_or_expose_provider_errors() {
    for (status, expected) in [
        (302, "status 302"),
        (403, "status 403"),
        (429, "rate limit"),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/comments"))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("location", "http://foreign.example/steal")
                    .set_body_json(json!({"secret":"token"})),
            )
            .mount(&server)
            .await;
        let error = NotionAdapter::new(config(&server.uri()))
            .unwrap()
            .post_message(
                &format!("notion:{PAGE}"),
                AdapterPostableMessage::markdown("hello"),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected));
        assert!(!error.contains("token"));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
    for body in ["not json".into(), "x".repeat(4 * 1024 * 1024 + 1)] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/comments"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&server)
            .await;
        assert!(
            NotionAdapter::new(config(&server.uri()))
                .unwrap()
                .post_message(
                    &format!("notion:{PAGE}"),
                    AdapterPostableMessage::markdown("hello")
                )
                .await
                .unwrap_err()
                .to_string()
                .contains("response is invalid")
        );
    }
}

#[tokio::test]
async fn review_astral_markdown_posts_use_bounded_utf16_chunks_without_splitting_scalars() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/comments"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id":COMMENT,"discussion_id":DISCUSSION})),
        )
        .mount(&server)
        .await;
    let text = "🚀".repeat(1000);
    NotionAdapter::new(config(&server.uri()))
        .unwrap()
        .post_message(
            &format!("notion:{PAGE}"),
            AdapterPostableMessage::markdown(&text),
        )
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    let chunks: Vec<_> = requests
        .iter()
        .map(|request| {
            request.body_json::<Value>().unwrap()["markdown"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert!(
        chunks
            .iter()
            .all(|chunk| chunk.encode_utf16().count() <= 1900)
    );
    assert_eq!(chunks.concat(), text);
    assert_eq!(chunks.len(), 2);
}
