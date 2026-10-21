//! Transliterated from eve's `public/channels/slack/api.test.ts`.
//!
//! eve stubs the global `fetch` and inspects the captured `calls` array. adam has no ambient
//! `fetch`; the equivalent here points [`SlackTransport`] at a [`wiremock::MockServer`] and reads
//! back `server.received_requests()` (arrival-ordered, exactly like eve's `calls`), decoding each
//! form body with [`decode_slack_api_body`].

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_protocol::JsonValue;
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use crate::api::{
    CallSlackApiInput, OnThreadTsChanged, SlackBinding, SlackBindingInput, SlackBotToken,
    SlackBotTokenContext, SlackPostInput, SlackTransport, SlackUploadFilesOptions,
    build_slack_binding, call_slack_api, resolve_slack_bot_token,
};
use crate::api_encoding::decode_slack_api_body;
use crate::card::{FileUpload, card, card_text};
use crate::testing::test_transport;

#[path = "slack_layout_history_tests.rs"]
mod slack_layout_history_tests;

fn transport(server: &MockServer) -> SlackTransport {
    test_transport(server)
}

/// eve's default `threadMessages` fixture (`buildFetchMock`'s parameter default).
fn default_thread_messages() -> JsonValue {
    json!([
        {
            "text": "Hello from user",
            "ts": "1700000000.123456",
            "thread_ts": "1700000000.000001",
            "user": "U01",
            "files": [
                {
                    "id": "F1",
                    "name": "report.csv",
                    "mimetype": "text/csv",
                    "url_private": "https://files.slack.com/a/b/report.csv",
                    "size": 128,
                }
            ],
        },
        {
            "text": "Hello from bot",
            "ts": "1700000001.000000",
            "thread_ts": "1700000000.000001",
            "bot_id": "B01",
        },
    ])
}

/// Mounts the same per-operation stub behaviour as eve's `buildFetchMock`: themed responses for
/// the upload flow, `conversations.replies`, and `conversations.open`, with a generic
/// `{ ok: true, ts: "1700000001.000001" }` fallback (lower priority, so it never shadows the
/// specific stubs above) for every other operation.
async fn mount_default_mocks(server: &MockServer, thread_messages: JsonValue) {
    Mock::given(method("POST"))
        .and(path("/api/files.getUploadURLExternal"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "upload_url": format!("{}/upload/abc", server.uri()),
            "file_id": "F1",
        })))
        .mount(server)
        .await;

    Mock::given(method("POST"))
        .and(path("/upload/abc"))
        .respond_with(ResponseTemplate::new(200).set_body_string("OK"))
        .mount(server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/files.completeUploadExternal"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "files": [{"id": "F1", "title": "report.csv"}],
        })))
        .mount(server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "messages": thread_messages,
        })))
        .mount(server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/conversations.open"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "channel": {"id": "D777"},
        })))
        .mount(server)
        .await;

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "ts": "1700000001.000001",
        })))
        .with_priority(10)
        .mount(server)
        .await;
}

fn build_binding(transport: SlackTransport, channel_id: &str, thread_ts: &str) -> SlackBinding {
    build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: channel_id.to_string(),
        thread_ts: thread_ts.to_string(),
        transport,
        ..Default::default()
    })
}

fn decode_body(request: &Request) -> JsonValue {
    let content_type = request
        .headers
        .get("content-type")
        .and_then(|value| value.to_str().ok());
    decode_slack_api_body(std::str::from_utf8(&request.body).unwrap(), content_type)
}

fn request_path(request: &Request) -> &str {
    request.url.path()
}

// ---- describe("callSlackApi encoding") ----

// Slack accepts form encoding on every endpoint but JSON on only a subset (conversations.replies
// rejects JSON). Lock in form so the partial-JSON endpoints don't silently break again.
#[tokio::test]
async fn call_slack_api_encoding_sends_every_slack_api_call_as_application_x_www_form_urlencoded() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let transport = transport(&server);

    for operation in [
        "conversations.replies",
        "conversations.history",
        "chat.postMessage",
        "chat.postEphemeral",
        "files.getUploadURLExternal",
        "files.completeUploadExternal",
        "assistant.threads.setStatus",
    ] {
        call_slack_api(CallSlackApiInput {
            bot_token: Some("xoxb-test".into()),
            context: SlackBotTokenContext::default(),
            operation: operation.to_string(),
            body: json!({"channel": "C01", "ts": "1700000000.000001"}),
            transport: transport.clone(),
        })
        .await
        .unwrap();
    }

    let requests = server.received_requests().await.unwrap();
    assert!(requests.len() >= 7);
    for request in &requests {
        assert_eq!(
            request
                .headers
                .get("content-type")
                .and_then(|value| value.to_str().ok()),
            Some("application/x-www-form-urlencoded")
        );
    }
}

// ---- describe("SlackHandle.uploadFiles") ----

#[tokio::test]
async fn slack_upload_blocks_caption_reaches_the_file_completion_body() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let binding = build_binding(transport(&server), "C01", "1.0");
    let blocks = vec![json!({"type":"section","text":{"type":"mrkdwn","text":"*Report*"}})];
    binding
        .slack
        .upload_files(
            &[FileUpload::new("report.txt", vec![1, 2, 3])],
            Some(&SlackUploadFilesOptions {
                blocks: Some(blocks.clone()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    let body = decode_body(&requests[2]);
    assert_eq!(body["blocks"], json!(blocks));
    assert!(body.get("initial_comment").is_none());
}

#[tokio::test]
async fn slack_upload_blocks_and_comments_fail_before_any_upload_even_for_empty_files() {
    let server = MockServer::start().await;
    let binding = build_binding(transport(&server), "C01", "1.0");
    for files in [vec![], vec![FileUpload::new("report.txt", vec![1, 2, 3])]] {
        let error = binding
            .slack
            .upload_files(
                &files,
                Some(&SlackUploadFilesOptions {
                    blocks: Some(vec![]),
                    initial_comment: Some(String::new()),
                    ..Default::default()
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "blocks cannot be used with initialComment"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn slack_handle_upload_files_runs_the_3_step_slack_upload_flow_per_file() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: "C01".to_string(),
        thread_ts: "1.0".to_string(),
        team_id: Some("T01".to_string()),
        transport: transport(&server),
        ..Default::default()
    });
    let slack = binding.slack;

    let bytes = b"hello,world\n1,2\n".to_vec();
    let byte_len = bytes.len();
    let result = slack
        .upload_files(
            &[FileUpload::new("report.csv", bytes).with_mime_type("text/csv")],
            Some(&SlackUploadFilesOptions {
                initial_comment: Some("*Report*".to_string()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    assert_eq!(result.file_ids, vec!["F1".to_string()]);

    let requests = server.received_requests().await.unwrap();
    let paths: Vec<&str> = requests.iter().map(request_path).collect();
    assert_eq!(
        paths,
        vec![
            "/api/files.getUploadURLExternal",
            "/upload/abc",
            "/api/files.completeUploadExternal",
        ]
    );

    let get_url_body = decode_body(&requests[0]);
    assert_eq!(get_url_body["filename"], json!("report.csv"));
    assert_eq!(get_url_body["length"], json!(byte_len.to_string()));

    assert_eq!(
        requests[1]
            .headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/octet-stream")
    );

    let complete_body = decode_body(&requests[2]);
    assert_eq!(complete_body["channel_id"], json!("C01"));
    assert_eq!(complete_body["thread_ts"], json!("1.0"));
    assert_eq!(complete_body["initial_comment"], json!("*Report*"));
    assert_eq!(
        complete_body["files"],
        json!([{"id": "F1", "title": "report.csv"}])
    );
}

#[tokio::test]
async fn slack_handle_upload_files_returns_an_empty_result_for_zero_files() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;

    let binding = build_binding(transport(&server), "C01", "1.0");
    let slack = binding.slack;

    let result = slack.upload_files(&[], None).await.unwrap();
    assert!(result.file_ids.is_empty());

    let requests = server.received_requests().await.unwrap();
    assert!(requests.is_empty());
}

#[tokio::test]
async fn slack_handle_upload_files_accepts_options_channel_id_and_options_thread_ts_overrides() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;

    let binding = build_binding(transport(&server), "C01", "1.0");
    let slack = binding.slack;

    slack
        .upload_files(
            &[FileUpload::new("x.bin", vec![1u8, 2, 3])],
            Some(&SlackUploadFilesOptions {
                channel_id: Some("CXYZ".to_string()),
                thread_ts: Some("9.9".to_string()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let complete = requests
        .iter()
        .rev()
        .find(|request| request_path(request).ends_with("/files.completeUploadExternal"))
        .expect("files.completeUploadExternal call");
    let body = decode_body(complete);
    assert_eq!(body["channel_id"], json!("CXYZ"));
    assert_eq!(body["thread_ts"], json!("9.9"));
}

#[tokio::test]
async fn slack_handle_upload_files_propagates_errors_from_files_get_upload_url_external() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": false,
            "error": "rate_limited",
        })))
        .mount(&server)
        .await;

    let binding = build_binding(transport(&server), "C01", "1.0");
    let slack = binding.slack;

    let error = slack
        .upload_files(&[FileUpload::new("x.bin", vec![1u8])], None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("rate_limited"));
}

// ---- describe("SlackThread.post with files") ----

#[tokio::test]
async fn slack_thread_post_with_files_markdown_files_posts_markdown_before_uploading_files() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    let markdown = "**Report attached**\n\n| Metric | Value |\n| --- | --- |\n| Net | +488 |";
    let posted = thread
        .post(SlackPostInput::markdown(markdown).with_files(vec![
            FileUpload::new("report.csv", vec![1u8, 2]).with_mime_type("text/csv"),
        ]))
        .await
        .unwrap();

    assert_eq!(posted.id, "1700000001.000001");

    let requests = server.received_requests().await.unwrap();
    let post = requests
        .iter()
        .find(|request| request_path(request).ends_with("/chat.postMessage"))
        .expect("chat.postMessage call");
    let post_body = decode_body(post);
    assert!(
        post_body["markdown_text"]
            .as_str()
            .unwrap()
            .contains("| Metric | Value |")
    );
    assert_eq!(post_body["thread_ts"], json!("1.0"));

    let complete = requests
        .iter()
        .find(|request| request_path(request).ends_with("/files.completeUploadExternal"))
        .expect("files.completeUploadExternal call");
    let complete_body = decode_body(complete);
    assert!(complete_body.get("initial_comment").is_none());
    assert_eq!(complete_body["channel_id"], json!("C01"));
    assert_eq!(complete_body["thread_ts"], json!("1.0"));
}

#[tokio::test]
async fn slack_thread_post_with_files_text_files_keeps_a_single_slack_upload_comment() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    thread
        .post(SlackPostInput::text("*Report attached*").with_files(vec![
            FileUpload::new("report.csv", vec![1u8, 2]).with_mime_type("text/csv"),
        ]))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    assert!(
        !requests
            .iter()
            .any(|request| request_path(request).ends_with("/chat.postMessage"))
    );

    let complete = requests
        .iter()
        .find(|request| request_path(request).ends_with("/files.completeUploadExternal"))
        .expect("files.completeUploadExternal call");
    assert_eq!(
        decode_body(complete)["initial_comment"],
        json!("*Report attached*")
    );
}

#[tokio::test]
async fn slack_thread_post_with_files_card_files_posts_the_card_via_chat_post_message_and_uploads_files_separately()
 {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    thread
        .post(
            SlackPostInput::card(card(vec![card_text("Here's the data:")]), None).with_files(vec![
                FileUpload::new("report.csv", vec![1u8]).with_mime_type("text/csv"),
            ]),
        )
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let post = requests
        .iter()
        .find(|request| request_path(request).ends_with("/chat.postMessage"))
        .expect("chat.postMessage call");
    assert!(decode_body(post).get("blocks").is_some());

    let complete = requests
        .iter()
        .find(|request| request_path(request).ends_with("/files.completeUploadExternal"))
        .expect("files.completeUploadExternal call");
    let complete_body = decode_body(complete);
    assert!(complete_body.get("initial_comment").is_none());
    assert_eq!(complete_body["channel_id"], json!("C01"));
    assert_eq!(complete_body["thread_ts"], json!("1.0"));
}

// ---- describe("Slack outbound text") ----

#[tokio::test]
async fn slack_outbound_text_preserves_literal_at_prefixed_tokens_in_markdown_and_text_posts() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    let mention = thread.mention_user("U012ABC456");
    assert_eq!(mention, "<@U012ABC456>");

    thread
        .post(format!("bump @scope/package and ping {mention}"))
        .await
        .unwrap();
    thread
        .post(SlackPostInput::text("email @support or ping <@U012ABC456>"))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let posts: Vec<&Request> = requests
        .iter()
        .filter(|request| request_path(request).ends_with("/chat.postMessage"))
        .collect();
    assert_eq!(posts.len(), 2);
    assert_eq!(
        decode_body(posts[0])["markdown_text"],
        json!("bump @scope/package and ping <@U012ABC456>")
    );
    assert_eq!(
        decode_body(posts[1])["text"],
        json!("email @support or ping <@U012ABC456>")
    );
}

#[tokio::test]
async fn slack_outbound_text_preserves_literal_at_prefixed_tokens_in_file_upload_comments() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    thread
        .post(
            SlackPostInput::text("report for @scope/package and <@U012ABC456>").with_files(vec![
                FileUpload::new("report.csv", vec![1u8]).with_mime_type("text/csv"),
            ]),
        )
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let complete = requests
        .iter()
        .find(|request| request_path(request).ends_with("/files.completeUploadExternal"))
        .expect("files.completeUploadExternal call");
    assert_eq!(
        decode_body(complete)["initial_comment"],
        json!("report for @scope/package and <@U012ABC456>")
    );
}

// ---- describe("SlackThread.refresh") ----

#[tokio::test]
async fn slack_thread_refresh_hydrates_recent_messages_with_the_eve_owned_slack_thread_shape() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1700000000.000001").thread;

    thread.refresh().await;

    // conversations.replies rejects JSON; lock in the form encoding at the public refresh
    // surface so replies never get silently dropped.
    let requests = server.received_requests().await.unwrap();
    let replies_call = requests
        .iter()
        .find(|request| request_path(request).ends_with("/conversations.replies"))
        .expect("conversations.replies call");
    assert_eq!(
        replies_call
            .headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/x-www-form-urlencoded")
    );

    let messages = thread.recent_messages();
    assert_eq!(messages.len(), 2);

    let first = &messages[0];
    assert_eq!(first.text, "Hello from user");
    assert_eq!(first.markdown, "Hello from user");
    assert_eq!(first.user, Some("U01".to_string()));
    assert_eq!(first.bot_id, None);
    assert_eq!(first.ts, "1700000000.123456");
    assert_eq!(first.thread_ts, "1700000000.000001");
    assert!(!first.is_me);
    let files = first
        .raw
        .get("files")
        .and_then(JsonValue::as_array)
        .expect("files array on raw message");
    assert_eq!(files.len(), 1);
    assert_eq!(
        files[0].as_object().and_then(|file| file.get("id")),
        Some(&json!("F1"))
    );

    let second = &messages[1];
    assert_eq!(second.text, "Hello from bot");
    assert_eq!(second.bot_id, Some("B01".to_string()));
    assert_eq!(second.ts, "1700000001.000000");
    assert_eq!(second.thread_ts, "1700000000.000001");
    assert!(!second.is_me);

    // eve's `"id" in firstMessage` / attachments / author / metadata absence check is a TS
    // object-shape assertion. `SlackThreadMessage` is a Rust struct with a fixed field set that
    // already has none of those fields, so it has no Rust equivalent to assert.
}

#[tokio::test]
async fn slack_thread_refresh_extracts_block_kit_and_legacy_attachment_content_for_text_less_replies()
 {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "messages": [
                {
                    "text": "",
                    "ts": "1700000000.123456",
                    "thread_ts": "1700000000.000001",
                    "bot_id": "B01",
                    "blocks": [
                        {"type": "section", "text": {"type": "mrkdwn", "text": "*Alert:* Service latency is high"}},
                        {"type": "section", "fields": [{"type": "mrkdwn", "text": "Region: us-east-1"}]},
                    ],
                    "attachments": [{"title": "Runbook", "text": "Restart the pods."}],
                }
            ],
        })))
        .mount(&server)
        .await;

    let thread = build_binding(transport(&server), "C01", "1700000000.000001").thread;

    thread.refresh().await;

    let messages = thread.recent_messages();
    let message = &messages[0];
    assert!(message.markdown.contains("Service latency is high"));
    assert!(message.markdown.contains("Region: us-east-1"));
    assert!(message.markdown.contains("Runbook"));
    assert!(message.markdown.contains("Restart the pods."));
}

#[tokio::test]
async fn slack_thread_refresh_survives_rich_text_links_whose_urls_contain_slack_control_characters()
{
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "messages": [
                {
                    "text": "plain reply",
                    "ts": "1700000000.123456",
                    "thread_ts": "1700000000.000001",
                    "user": "U01",
                },
                {
                    "text": "",
                    "ts": "1700000000.123457",
                    "thread_ts": "1700000000.000001",
                    "bot_id": "B01",
                    "blocks": [
                        {
                            "type": "rich_text",
                            "elements": [
                                {
                                    "type": "rich_text_section",
                                    "elements": [
                                        {"type": "link", "url": "https://example.com/?q=a|b", "text": "incident link"}
                                    ],
                                }
                            ],
                        }
                    ],
                },
            ],
        })))
        .mount(&server)
        .await;

    let thread = build_binding(transport(&server), "C01", "1700000000.000001").thread;

    thread.refresh().await;

    let messages = thread.recent_messages();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].markdown, "plain reply");
    assert!(messages[1].markdown.contains("incident link"));
    assert!(messages[1].markdown.contains("https://example.com/?q=a|b"));
}

#[tokio::test]
async fn slack_thread_refresh_shares_one_conversations_replies_request_across_overlapping_refreshes()
 {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({
                    "ok": true,
                    "messages": [{"text": "loaded once", "ts": "1.0", "user": "U01"}],
                }))
                .set_delay(Duration::from_millis(50)),
        )
        .mount(&server)
        .await;

    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    // eve asserts `expect(second).toBe(first)`: calling `refresh()` twice synchronously returns
    // the *same* in-flight promise. Rust's `refresh()` returns an opaque future per call rather
    // than a shareable handle, so the coalescing behaviour is instead observed the way it
    // matters: two concurrent refreshes against a response that only resolves after a delay must
    // still produce exactly one `conversations.replies` request.
    tokio::join!(thread.refresh(), thread.refresh());

    let requests = server.received_requests().await.unwrap();
    let replies_requests = requests
        .iter()
        .filter(|request| request_path(request).ends_with("/conversations.replies"))
        .count();
    assert_eq!(replies_requests, 1);
    assert_eq!(thread.recent_messages().len(), 1);
}

#[tokio::test]
async fn slack_thread_refresh_starts_a_new_request_after_the_previous_refresh_completes() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    thread.refresh().await;
    let first_snapshot = thread.recent_messages();
    thread.refresh().await;

    let requests = server.received_requests().await.unwrap();
    let replies_requests = requests
        .iter()
        .filter(|request| request_path(request).ends_with("/conversations.replies"))
        .count();
    assert_eq!(replies_requests, 2);
    // eve additionally asserts `thread.recentMessages` is a *new* array object
    // (`not.toBe(firstSnapshot)`) — a reference-identity check with no Rust equivalent for a
    // value-typed `Vec`. The request count above is what actually distinguishes "started a new
    // request" from the coalescing test.
    assert_eq!(first_snapshot.len(), 2);
    assert_eq!(thread.recent_messages().len(), 2);
}

#[tokio::test]
async fn slack_thread_refresh_preserves_loaded_messages_when_a_later_refresh_fails() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "messages": default_thread_messages(),
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    thread.refresh().await;
    let loaded_messages = thread.recent_messages();
    assert_eq!(loaded_messages.len(), 2);

    thread.refresh().await;

    assert_eq!(thread.recent_messages(), loaded_messages);
}

#[tokio::test]
async fn slack_thread_refresh_marks_only_replies_from_the_bound_slack_app_as_mine() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "messages": [
                {
                    "app_id": "A_SELF",
                    "bot_id": "B_SELF",
                    "text": "own user-attributed reply",
                    "ts": "1.1",
                    "user": "U_SELF",
                },
                {
                    "app_id": "A_OTHER",
                    "bot_id": "B_OTHER",
                    "text": "other bot reply",
                    "ts": "1.2",
                    "user": "U_OTHER",
                },
                {
                    "app_id": "A_SELF",
                    "bot_id": "B_SELF",
                    "text": "own app-attributed reply",
                    "ts": "1.3",
                },
            ],
        })))
        .mount(&server)
        .await;

    let binding = build_slack_binding(SlackBindingInput {
        app_id: Some("A_SELF".to_string()),
        bot_token: Some("xoxb-test".into()),
        bot_user_id: Some("U_SELF".to_string()),
        channel_id: "C01".to_string(),
        thread_ts: "1.0".to_string(),
        transport: transport(&server),
        ..Default::default()
    });
    let thread = binding.thread;

    thread.refresh().await;

    let is_me: Vec<bool> = thread
        .recent_messages()
        .iter()
        .map(|message| message.is_me)
        .collect();
    assert_eq!(is_me, vec![true, false, true]);
}

// ---- describe("SlackThread.listParticipants") ----

#[tokio::test]
async fn slack_thread_list_participants_returns_unique_human_user_ids_in_first_appearance_order() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "messages": [
                {"text": "root", "ts": "1.0", "user": "U01"},
                {"text": "bot reply", "ts": "1.1", "thread_ts": "1.0", "user": "UAPP", "bot_id": "B01"},
                {"text": "second person", "ts": "1.2", "thread_ts": "1.0", "user": "U02"},
                {"text": "starter again", "ts": "1.3", "thread_ts": "1.0", "user": "U01"},
                {"text": "system message", "ts": "1.4", "thread_ts": "1.0"},
            ],
        })))
        .mount(&server)
        .await;

    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    let participants = thread.list_participants().await;
    assert_eq!(participants, vec!["U01".to_string(), "U02".to_string()]);
    assert_eq!(thread.recent_messages().len(), 5);

    let requests = server.received_requests().await.unwrap();
    let replies_requests = requests
        .iter()
        .filter(|request| request_path(request).ends_with("/conversations.replies"))
        .count();
    assert_eq!(replies_requests, 1);
}

// ---- describe("SlackThread.postEphemeral") ----

#[tokio::test]
async fn slack_thread_post_ephemeral_posts_via_chat_post_ephemeral_with_user_channel_thread_ts() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    thread
        .post_ephemeral("U99", SlackPostInput::text("psst"))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let call = requests
        .iter()
        .find(|request| request_path(request).ends_with("/chat.postEphemeral"))
        .expect("chat.postEphemeral call");
    let body = decode_body(call);
    assert_eq!(body["user"], json!("U99"));
    assert_eq!(body["channel"], json!("C01"));
    assert_eq!(body["thread_ts"], json!("1.0"));
    assert_eq!(body["text"], json!("psst"));
}

// ---- describe("SlackThread.postDirectMessage") ----

#[tokio::test]
async fn slack_thread_post_direct_message_opens_the_im_conversation_and_posts_to_it_without_a_thread_ts()
 {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    let posted = thread
        .post_direct_message("U99", SlackPostInput::text("for your eyes only"))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let open = requests
        .iter()
        .find(|request| request_path(request).ends_with("/conversations.open"))
        .expect("conversations.open call");
    assert_eq!(decode_body(open)["users"], json!("U99"));

    let post = requests
        .iter()
        .find(|request| request_path(request).ends_with("/chat.postMessage"))
        .expect("chat.postMessage call");
    let post_body = decode_body(post);
    assert_eq!(post_body["channel"], json!("D777"));
    assert!(post_body.get("thread_ts").is_none());
    assert_eq!(post_body["text"], json!("for your eyes only"));
    assert_eq!(posted.id, "1700000001.000001");
}

// ---- describe("auto-anchor on first post") ----

fn anchor_recorder() -> (Arc<Mutex<Vec<String>>>, OnThreadTsChanged) {
    let anchors = Arc::new(Mutex::new(Vec::new()));
    let recorder = anchors.clone();
    let callback: OnThreadTsChanged = Arc::new(move |ts: &str| {
        recorder.lock().push(ts.to_string());
    });
    (anchors, callback)
}

#[tokio::test]
async fn auto_anchor_on_first_post_first_chat_post_message_on_an_unanchored_binding_adopts_its_own_ts_as_the_thread_root()
 {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let (anchors, on_thread_ts_changed) = anchor_recorder();

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: "C01".to_string(),
        thread_ts: String::new(),
        transport: transport(&server),
        on_thread_ts_changed: Some(on_thread_ts_changed),
        ..Default::default()
    });
    let thread = binding.thread;
    let slack = binding.slack;

    assert_eq!(slack.thread_ts(), "");

    let first = thread.post("first reply").await.unwrap();

    assert_eq!(first.id, "1700000001.000001");
    assert_eq!(
        anchors.lock().clone(),
        vec!["1700000001.000001".to_string()]
    );
    assert_eq!(slack.thread_ts(), "1700000001.000001");

    // The first post itself lands at the channel root (no thread_ts in body) because the anchor
    // is set AFTER Slack assigns the ts.
    let requests = server.received_requests().await.unwrap();
    let first_call = requests
        .iter()
        .find(|request| request_path(request).ends_with("/chat.postMessage"))
        .expect("chat.postMessage call");
    assert!(decode_body(first_call).get("thread_ts").is_none());
}

#[tokio::test]
async fn auto_anchor_on_first_post_subsequent_posts_thread_under_the_anchored_ts() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "").thread;

    thread.post("first").await.unwrap();
    thread.post("second").await.unwrap();
    thread.post("third").await.unwrap();

    let requests = server.received_requests().await.unwrap();
    let post_calls: Vec<&Request> = requests
        .iter()
        .filter(|request| request_path(request).ends_with("/chat.postMessage"))
        .collect();
    assert_eq!(post_calls.len(), 3);
    assert!(decode_body(post_calls[0]).get("thread_ts").is_none());
    assert_eq!(
        decode_body(post_calls[1])["thread_ts"],
        json!("1700000001.000001")
    );
    assert_eq!(
        decode_body(post_calls[2])["thread_ts"],
        json!("1700000001.000001")
    );
}

#[tokio::test]
async fn auto_anchor_on_first_post_does_not_anchor_when_the_binding_already_has_a_thread_ts() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let (anchors, on_thread_ts_changed) = anchor_recorder();

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: "C01".to_string(),
        thread_ts: "1700000000.000999".to_string(),
        transport: transport(&server),
        on_thread_ts_changed: Some(on_thread_ts_changed),
        ..Default::default()
    });
    let thread = binding.thread;
    let slack = binding.slack;

    thread.post("hello").await.unwrap();

    assert!(anchors.lock().is_empty());
    assert_eq!(slack.thread_ts(), "1700000000.000999");
}

#[tokio::test]
async fn auto_anchor_on_first_post_does_not_anchor_on_post_ephemeral() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let (anchors, on_thread_ts_changed) = anchor_recorder();

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: "C01".to_string(),
        thread_ts: String::new(),
        transport: transport(&server),
        on_thread_ts_changed: Some(on_thread_ts_changed),
        ..Default::default()
    });
    let thread = binding.thread;
    let slack = binding.slack;

    thread
        .post_ephemeral("U99", SlackPostInput::text("psst"))
        .await
        .unwrap();

    assert!(anchors.lock().is_empty());
    assert_eq!(slack.thread_ts(), "");
}

#[tokio::test]
async fn auto_anchor_on_first_post_anchors_before_uploading_files_for_a_markdown_post() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let (anchors, on_thread_ts_changed) = anchor_recorder();

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: "C01".to_string(),
        thread_ts: String::new(),
        transport: transport(&server),
        on_thread_ts_changed: Some(on_thread_ts_changed),
        ..Default::default()
    });
    let thread = binding.thread;
    let slack = binding.slack;

    thread
        .post(
            SlackPostInput::markdown("**Report attached**").with_files(vec![
                FileUpload::new("report.csv", vec![1u8]).with_mime_type("text/csv"),
            ]),
        )
        .await
        .unwrap();

    assert_eq!(
        anchors.lock().clone(),
        vec!["1700000001.000001".to_string()]
    );
    assert_eq!(slack.thread_ts(), "1700000001.000001");

    let requests = server.received_requests().await.unwrap();
    let post = requests
        .iter()
        .find(|request| request_path(request).ends_with("/chat.postMessage"))
        .expect("chat.postMessage call");
    assert!(decode_body(post).get("thread_ts").is_none());

    let complete = requests
        .iter()
        .find(|request| request_path(request).ends_with("/files.completeUploadExternal"))
        .expect("files.completeUploadExternal call");
    assert_eq!(
        decode_body(complete)["thread_ts"],
        json!("1700000001.000001")
    );
}

#[tokio::test]
async fn auto_anchor_on_first_post_does_not_anchor_on_an_upload_only_text_file_post() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let (anchors, on_thread_ts_changed) = anchor_recorder();

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: "C01".to_string(),
        thread_ts: String::new(),
        transport: transport(&server),
        on_thread_ts_changed: Some(on_thread_ts_changed),
        ..Default::default()
    });
    let thread = binding.thread;
    let slack = binding.slack;

    thread
        .post(SlackPostInput::text("*Report attached*").with_files(vec![
            FileUpload::new("report.csv", vec![1u8]).with_mime_type("text/csv"),
        ]))
        .await
        .unwrap();

    assert!(anchors.lock().is_empty());
    assert_eq!(slack.thread_ts(), "");
}

#[tokio::test]
async fn auto_anchor_on_first_post_enables_start_typing_after_a_post_anchors_the_thread() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "").thread;

    thread.start_typing(Some("Pre-anchor")).await;
    let requests_before = server.received_requests().await.unwrap();
    assert!(
        !requests_before
            .iter()
            .any(|request| request_path(request).ends_with("/assistant.threads.setStatus"))
    );

    thread.post("anchor").await.unwrap();
    thread.start_typing(Some("Post-anchor")).await;

    let requests = server.received_requests().await.unwrap();
    let set_status = requests
        .iter()
        .find(|request| request_path(request).ends_with("/assistant.threads.setStatus"))
        .expect("assistant.threads.setStatus call");
    assert_eq!(
        decode_body(set_status)["thread_ts"],
        json!("1700000001.000001")
    );
}

#[tokio::test]
async fn auto_anchor_on_first_post_sends_assistant_status_as_plain_text() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let thread = build_binding(transport(&server), "C01", "1.0").thread;

    thread
        .start_typing(Some("**Considering turbo tasks**"))
        .await;

    let requests = server.received_requests().await.unwrap();
    let set_status = requests
        .iter()
        .find(|request| request_path(request).ends_with("/assistant.threads.setStatus"))
        .expect("assistant.threads.setStatus call");
    let body = decode_body(set_status);
    assert_eq!(body["status"], json!("Considering turbo tasks"));
    assert_eq!(body["loading_messages"], json!(["Considering turbo tasks"]));
}

#[tokio::test]
async fn auto_anchor_on_first_post_invokes_on_thread_ts_changed_exactly_once_even_on_concurrent_first_posts()
 {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;
    let (anchors, on_thread_ts_changed) = anchor_recorder();

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some("xoxb-test".into()),
        channel_id: "C01".to_string(),
        thread_ts: String::new(),
        transport: transport(&server),
        on_thread_ts_changed: Some(on_thread_ts_changed),
        ..Default::default()
    });
    let thread = binding.thread;

    let (a, b, c) = tokio::join!(thread.post("a"), thread.post("b"), thread.post("c"));
    a.unwrap();
    b.unwrap();
    c.unwrap();

    assert_eq!(anchors.lock().len(), 1);
}

// ---- describe("Slack bot token context") ----

#[tokio::test]
async fn slack_bot_token_context_passes_explicit_identity_to_a_context_aware_token_provider() {
    let server = MockServer::start().await;
    mount_default_mocks(&server, default_thread_messages()).await;

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_clone = calls.clone();
    let bot_token = SlackBotToken::provider(move |context: SlackBotTokenContext| {
        calls_clone.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            context,
            SlackBotTokenContext {
                team_id: Some("T01".to_string())
            }
        );
        Ok("xoxb-team-one".to_string())
    });

    call_slack_api(CallSlackApiInput {
        bot_token: Some(bot_token),
        context: SlackBotTokenContext {
            team_id: Some("T01".to_string()),
        },
        operation: "auth.test".to_string(),
        body: json!({}),
        transport: transport(&server),
    })
    .await
    .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn slack_bot_token_context_keeps_zero_argument_token_providers_supported() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_clone = calls.clone();
    let bot_token = SlackBotToken::provider(move |_context: SlackBotTokenContext| {
        calls_clone.fetch_add(1, Ordering::SeqCst);
        Ok("xoxb-legacy".to_string())
    });

    let env = crate::env::map_env(crate::env::MapEnv::new());
    let token = resolve_slack_bot_token(
        Some(&bot_token),
        &SlackBotTokenContext {
            team_id: Some("T01".to_string()),
        },
        &env,
    )
    .await
    .unwrap();

    assert_eq!(token, "xoxb-legacy");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
