//! Transliteration of eve's `public/channels/slack/attachments.test.ts`
//! (`collectSlackFileParts`, `createSlackFetchFile`, `collectInboundFileParts`,
//! `buildSlackTurnMessage`).
//!
//! ## `createSlackFetchFile` end-to-end coverage
//!
//! `create_slack_fetch_file` only performs the outbound HTTP GET for a URL that
//! [`is_slack_file_url`] accepts: `https://files.slack.com/...` or
//! `https://*.enterprise.slack.com/files/...` — real Slack hostnames over TLS. This crate's only
//! HTTP mocking dependency is `wiremock` 0.6, which serves plain HTTP only (no TLS/HTTPS
//! support), so a `wiremock` server can never itself be `files.slack.com`. The tests below use
//! `create_slack_fetch_file`'s `base_url_override` seam (mirrors
//! `adam-channel-linear`'s `LinearInboundImagesOptions::base_url_override`) instead: the URL
//! passed to `fetch_file` is still a real, `is_slack_file_url`-accepted Slack URL — the security
//! check runs unmodified — and only the already-authorized outbound request's scheme+authority
//! is rewritten to the `wiremock` server's origin before the GET fires. That is enough to
//! observe the real outgoing request (the `Authorization: Bearer <token>` header, response
//! status handling, HTML-sign-in detection, and media type passthrough) end to end, so eve's
//! "fetches the upstream Slack file URL with the bot token and returns a FetchFileResult",
//! "fetches Enterprise Grid Slack file URLs with the bot token", "throws on non-2xx responses",
//! "rejects HTML returned for a private Slack file", and the `Authorization`-header half of
//! "resolves function-shaped bot tokens for the session's installation workspace" are all
//! transliterated as real `create_slack_fetch_file` tests below, production callers just pass
//! `base_url_override: None`.

use std::sync::Arc;

use adam_channel::adapter::FetchFileContext;
use adam_channel::upload_policy::{
    AllowedMediaTypes, UploadPolicy, UploadPolicyInput, merge_upload_policy,
};
use adam_protocol::{FileData, JsonObject, UserContent, UserContentPart};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::json;
use url::Url;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::BoxError;
use crate::api::{
    SlackBindingInput, SlackBotToken, SlackBotTokenContext, SlackThread, build_slack_binding,
};
use crate::attachments::{
    build_slack_turn_message, collect_inbound_file_parts, collect_slack_file_parts,
    create_slack_fetch_file, is_slack_file_url,
};
use crate::chat_adapter_slack::webhook::SlackFileKind;
use crate::env::{MapEnv, map_env};
use crate::inbound::SlackAttachment;
use crate::testing::test_transport;

fn make_attachment(
    id: &str,
    kind: SlackFileKind,
    url: Option<&str>,
    name: Option<&str>,
    mime_type: Option<&str>,
    size: Option<u64>,
) -> SlackAttachment {
    SlackAttachment {
        id: id.to_string(),
        kind,
        url: url.map(str::to_string),
        name: name.map(str::to_string),
        mime_type: mime_type.map(str::to_string),
        size,
    }
}

fn default_policy() -> UploadPolicy {
    merge_upload_policy(UploadPolicyInput::Default, None).expect("default policy")
}

fn disabled_policy() -> UploadPolicy {
    merge_upload_policy(UploadPolicyInput::Disabled, None).expect("disabled policy")
}

fn zero_bytes_policy() -> UploadPolicy {
    merge_upload_policy(
        UploadPolicyInput::Partial {
            max_bytes: Some(0),
            allowed_media_types: None,
        },
        None,
    )
    .expect("zero-byte policy")
}

fn empty_media_types_policy() -> UploadPolicy {
    merge_upload_policy(
        UploadPolicyInput::Partial {
            max_bytes: None,
            allowed_media_types: Some(AllowedMediaTypes::List(Vec::new())),
        },
        None,
    )
    .expect("empty allowlist policy")
}

/// Unwraps a URL-backed `UserContentPart::File`, panicking with a useful message otherwise.
fn expect_file_part(part: &UserContentPart) -> (&Url, &str, Option<&str>) {
    match part {
        UserContentPart::File {
            data: FileData::Url(url),
            media_type,
            filename,
            ..
        } => (url, media_type.as_str(), filename.as_deref()),
        other => panic!("expected a URL-backed file part, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// collectSlackFileParts
// ---------------------------------------------------------------------------------------------

#[test]
fn emits_one_file_part_per_supported_attachment() {
    let attachments = vec![
        make_attachment(
            "F0",
            SlackFileKind::File,
            Some("https://files.slack.com/a/b/report.csv"),
            Some("report.csv"),
            Some("text/csv"),
            Some(512),
        ),
        make_attachment(
            "F1",
            SlackFileKind::Image,
            Some("https://files.slack.com/a/b/cat.png"),
            Some("cat.png"),
            Some("image/png"),
            Some(4_096),
        ),
    ];

    let parts = collect_slack_file_parts(&attachments, &default_policy());

    assert_eq!(parts.len(), 2);

    let (url, media_type, filename) = expect_file_part(&parts[0]);
    assert_eq!(url.as_str(), "https://files.slack.com/a/b/report.csv");
    assert_eq!(media_type, "text/csv");
    assert_eq!(filename, Some("report.csv"));

    let (url, media_type, filename) = expect_file_part(&parts[1]);
    assert_eq!(url.as_str(), "https://files.slack.com/a/b/cat.png");
    assert_eq!(media_type, "image/png");
    assert_eq!(filename, Some("cat.png"));
}

#[test]
fn skips_audio_and_video_attachments() {
    let attachments = vec![
        make_attachment(
            "F0",
            SlackFileKind::Audio,
            Some("https://files.slack.com/a/b/voice.m4a"),
            None,
            Some("audio/mp4"),
            None,
        ),
        make_attachment(
            "F1",
            SlackFileKind::Video,
            Some("https://files.slack.com/a/b/clip.mp4"),
            None,
            Some("video/mp4"),
            None,
        ),
        make_attachment(
            "F2",
            SlackFileKind::Image,
            Some("https://files.slack.com/a/b/cat.png"),
            None,
            Some("image/png"),
            None,
        ),
    ];

    let parts = collect_slack_file_parts(&attachments, &default_policy());

    assert_eq!(parts.len(), 1);
    let (_, media_type, _) = expect_file_part(&parts[0]);
    assert_eq!(media_type, "image/png");
}

#[test]
fn drops_attachments_missing_a_url_nothing_for_fetch_file_to_fetch() {
    let attachments = vec![
        make_attachment(
            "F0",
            SlackFileKind::File,
            None,
            Some("ghost.csv"),
            Some("text/csv"),
            None,
        ),
        make_attachment(
            "F1",
            SlackFileKind::File,
            Some("https://files.slack.com/a/b/real.csv"),
            None,
            Some("text/csv"),
            None,
        ),
    ];

    let parts = collect_slack_file_parts(&attachments, &default_policy());

    assert_eq!(parts.len(), 1);
    let (url, _, _) = expect_file_part(&parts[0]);
    assert_eq!(url.as_str(), "https://files.slack.com/a/b/real.csv");
}

#[test]
fn falls_back_to_a_generic_media_type_when_the_attachment_lacks_one() {
    let attachments = vec![make_attachment(
        "F0",
        SlackFileKind::File,
        Some("https://files.slack.com/a/b/blob"),
        Some("blob"),
        None,
        None,
    )];

    let parts = collect_slack_file_parts(&attachments, &default_policy());

    let (_, media_type, _) = expect_file_part(&parts[0]);
    assert_eq!(media_type, "application/octet-stream");
}

#[test]
fn synthesizes_a_filename_when_none_is_supplied() {
    let attachments = vec![
        make_attachment(
            "F0",
            SlackFileKind::File,
            Some("https://files.slack.com/a/b/x.csv"),
            None,
            Some("text/csv"),
            None,
        ),
        make_attachment(
            "F1",
            SlackFileKind::File,
            Some("https://files.slack.com/a/b/y.csv"),
            None,
            Some("text/csv"),
            None,
        ),
    ];

    let parts = collect_slack_file_parts(&attachments, &default_policy());

    let (_, _, filename0) = expect_file_part(&parts[0]);
    let (_, _, filename1) = expect_file_part(&parts[1]);
    assert_eq!(filename0, Some("attachment-0"));
    assert_eq!(filename1, Some("attachment-1"));
}

#[test]
fn passes_all_url_backed_attachments_through_when_size_is_unknown_at_collection_time() {
    let policy = merge_upload_policy(
        UploadPolicyInput::Partial {
            max_bytes: Some(1_024),
            allowed_media_types: None,
        },
        None,
    )
    .expect("policy");
    let attachments = vec![
        make_attachment(
            "F0",
            SlackFileKind::File,
            Some("https://files.slack.com/a/b/huge.csv"),
            None,
            Some("text/csv"),
            Some(4_096),
        ),
        make_attachment(
            "F1",
            SlackFileKind::File,
            Some("https://files.slack.com/a/b/ok.csv"),
            None,
            Some("text/csv"),
            Some(256),
        ),
    ];

    let parts = collect_slack_file_parts(&attachments, &policy);

    assert_eq!(parts.len(), 2);
    let (url0, _, _) = expect_file_part(&parts[0]);
    let (url1, _, _) = expect_file_part(&parts[1]);
    assert_eq!(url0.as_str(), "https://files.slack.com/a/b/huge.csv");
    assert_eq!(url1.as_str(), "https://files.slack.com/a/b/ok.csv");
}

#[test]
fn drops_attachments_whose_media_type_is_not_in_the_policy_allowlist() {
    let policy = merge_upload_policy(
        UploadPolicyInput::Partial {
            max_bytes: None,
            allowed_media_types: Some(AllowedMediaTypes::List(vec!["image/*".to_string()])),
        },
        None,
    )
    .expect("policy");
    let attachments = vec![
        make_attachment(
            "F0",
            SlackFileKind::File,
            Some("https://files.slack.com/a/b/x.csv"),
            None,
            Some("text/csv"),
            None,
        ),
        make_attachment(
            "F1",
            SlackFileKind::Image,
            Some("https://files.slack.com/a/b/cat.png"),
            None,
            Some("image/png"),
            None,
        ),
    ];

    let parts = collect_slack_file_parts(&attachments, &policy);

    assert_eq!(parts.len(), 1);
    let (_, media_type, _) = expect_file_part(&parts[0]);
    assert_eq!(media_type, "image/png");
}

#[test]
fn returns_an_empty_array_when_the_message_has_no_attachments() {
    assert_eq!(
        collect_slack_file_parts(&[], &default_policy()),
        Vec::<UserContentPart>::new()
    );
}

// ---------------------------------------------------------------------------------------------
// createSlackFetchFile / is_slack_file_url
// ---------------------------------------------------------------------------------------------

async fn assert_fetch_file_returns_none(url: &str) {
    let fetch_file = create_slack_fetch_file(
        Some(SlackBotToken::from("xoxb-test-token")),
        reqwest::Client::new(),
        map_env(MapEnv::new()),
        None,
    );

    let result = fetch_file(url.to_string(), None)
        .await
        .unwrap_or_else(|error| panic!("fetch_file({url}) should not error, got {error}"));

    assert!(
        result.is_none(),
        "fetch_file({url}) should return None for a non-Slack URL"
    );
}

#[tokio::test]
async fn returns_none_for_non_slack_url_plain_https_host() {
    assert_fetch_file_returns_none("https://example.com/not-slack.png").await;
}

#[tokio::test]
async fn returns_none_for_non_slack_url_files_slack_com_lookalike_subdomain() {
    assert_fetch_file_returns_none("https://files.slack.com.example.com/not-slack.png").await;
}

#[tokio::test]
async fn returns_none_for_non_slack_url_enterprise_slack_com_lookalike_subdomain() {
    assert_fetch_file_returns_none(
        "https://vercel.enterprise.slack.com.example.com/files/U123/F123/story.md",
    )
    .await;
}

#[tokio::test]
async fn returns_none_for_non_slack_url_enterprise_grid_over_plain_http() {
    assert_fetch_file_returns_none("http://vercel.enterprise.slack.com/files/U123/F123/story.md")
        .await;
}

#[tokio::test]
async fn returns_none_for_non_slack_url_enterprise_grid_wrong_path() {
    assert_fetch_file_returns_none(
        "https://vercel.enterprise.slack.com/not-files/U123/F123/story.md",
    )
    .await;
}

#[test]
fn is_slack_file_url_recognizes_files_slack_com() {
    assert!(is_slack_file_url("https://files.slack.com/a/b/cat.png"));
}

#[test]
fn is_slack_file_url_recognizes_enterprise_grid_file_urls() {
    assert!(is_slack_file_url(
        "https://vercel.enterprise.slack.com/files/U123/F123/story.md"
    ));
    assert!(is_slack_file_url(
        "https://enterprise.slack.com/files/U123/F123/story.md"
    ));
}

#[test]
fn is_slack_file_url_rejects_non_slack_urls() {
    for url in [
        "https://example.com/not-slack.png",
        "https://files.slack.com.example.com/not-slack.png",
        "https://vercel.enterprise.slack.com.example.com/files/U123/F123/story.md",
        "http://vercel.enterprise.slack.com/files/U123/F123/story.md",
        "https://vercel.enterprise.slack.com/not-files/U123/F123/story.md",
    ] {
        assert!(!is_slack_file_url(url), "expected {url} to be rejected");
    }
}

/// This can observe the resolved `SlackBotTokenContext` (by making the provider error out
/// before the HTTP GET), which is enough to check *which* installation workspace the token
/// provider was resolved with without needing a mock server at all.
#[tokio::test]
async fn resolves_function_shaped_bot_tokens_for_the_sessions_installation_workspace() {
    let observed: Arc<Mutex<Vec<SlackBotTokenContext>>> = Arc::new(Mutex::new(Vec::new()));
    let recorder = observed.clone();
    let token = SlackBotToken::async_provider(move |context| {
        let recorder = recorder.clone();
        async move {
            recorder.lock().push(context);
            Err::<String, BoxError>("token provider deliberately errored for this test".into())
        }
    });
    let fetch_file = create_slack_fetch_file(
        Some(token),
        reqwest::Client::new(),
        map_env(MapEnv::new()),
        None,
    );

    let mut state = JsonObject::new();
    state.insert("installationTeamId".to_string(), json!("T_INSTALLATION"));
    state.insert("teamId".to_string(), json!("T_ACTOR"));
    let context = FetchFileContext { state };

    let result = fetch_file("https://files.slack.com/x".to_string(), Some(context)).await;

    assert!(
        result.is_err(),
        "the deliberate provider error should propagate"
    );
    let contexts = observed.lock().clone();
    assert_eq!(contexts.len(), 1);
    assert_eq!(contexts[0].team_id.as_deref(), Some("T_INSTALLATION"));
}

/// A `fetch_file` pointed at a `wiremock` server via `base_url_override`, so the outbound
/// request is real HTTP the server actually receives. `is_slack_file_url` still runs against the
/// real Slack URL passed in — only the destination of the already-authorized request moves.
async fn fetch_file_over_wiremock(
    server: &MockServer,
    bot_token: SlackBotToken,
) -> impl Fn(
    String,
    Option<FetchFileContext>,
) -> crate::BoxFuture<
    'static,
    Result<Option<adam_channel::adapter::FetchFileResult>, BoxError>,
> + Send
+ Sync
+ 'static {
    create_slack_fetch_file(
        Some(bot_token),
        reqwest::Client::new(),
        map_env(MapEnv::new()),
        Some(server.uri()),
    )
}

/// eve: "fetches the upstream Slack file URL with the bot token and returns a FetchFileResult".
#[tokio::test]
async fn fetches_the_upstream_slack_file_url_with_the_bot_token_and_returns_a_fetch_file_result() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/a/b/cat.png"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_bytes(vec![1u8, 2, 3, 4])
                .insert_header("content-type", "image/png"),
        )
        .mount(&server)
        .await;

    let fetch_file =
        fetch_file_over_wiremock(&server, SlackBotToken::from("xoxb-test-token")).await;
    let result = fetch_file("https://files.slack.com/a/b/cat.png".to_string(), None)
        .await
        .expect("fetch should succeed")
        .expect("a Slack file URL should resolve to Some");

    assert_eq!(result.bytes.as_ref(), &[1, 2, 3, 4]);
    assert_eq!(result.media_type.as_deref(), Some("image/png"));

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].url.path(), "/a/b/cat.png");
    assert_eq!(
        requests[0]
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok()),
        Some("Bearer xoxb-test-token")
    );
}

/// eve: "fetches Enterprise Grid Slack file URLs with the bot token".
#[tokio::test]
async fn fetches_enterprise_grid_slack_file_urls_with_the_bot_token() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/files/U123/F123/story.md"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![1u8]))
        .mount(&server)
        .await;

    let fetch_file =
        fetch_file_over_wiremock(&server, SlackBotToken::from("xoxb-test-token")).await;
    let url = "https://vercel.enterprise.slack.com/files/U123/F123/story.md";
    fetch_file(url.to_string(), None)
        .await
        .expect("fetch should succeed")
        .expect("an Enterprise Grid Slack file URL should resolve to Some");

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].url.path(), "/files/U123/F123/story.md");
    assert_eq!(
        requests[0]
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok()),
        Some("Bearer xoxb-test-token")
    );
}

/// eve: "resolves function-shaped bot tokens for the session's installation workspace" —
/// the `Authorization`-header half, exercised end to end through `wiremock`.
#[tokio::test]
async fn resolves_function_shaped_bot_tokens_and_sends_the_resolved_token_as_bearer_auth() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/x"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![0u8]))
        .mount(&server)
        .await;

    let observed: Arc<Mutex<Vec<SlackBotTokenContext>>> = Arc::new(Mutex::new(Vec::new()));
    let recorder = observed.clone();
    let token = SlackBotToken::async_provider(move |context| {
        let recorder = recorder.clone();
        async move {
            recorder.lock().push(context);
            Ok::<String, BoxError>("xoxb-rotated-token".to_string())
        }
    });
    let fetch_file = create_slack_fetch_file(
        Some(token),
        reqwest::Client::new(),
        map_env(MapEnv::new()),
        Some(server.uri()),
    );

    let mut state = JsonObject::new();
    state.insert("installationTeamId".to_string(), json!("T_INSTALLATION"));
    state.insert("teamId".to_string(), json!("T_ACTOR"));
    let context = FetchFileContext { state };

    fetch_file("https://files.slack.com/x".to_string(), Some(context))
        .await
        .expect("fetch should succeed")
        .expect("a Slack file URL should resolve to Some");

    let contexts = observed.lock().clone();
    assert_eq!(contexts.len(), 1);
    assert_eq!(contexts[0].team_id.as_deref(), Some("T_INSTALLATION"));

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok()),
        Some("Bearer xoxb-rotated-token")
    );
}

/// eve: "throws on non-2xx responses".
#[tokio::test]
async fn throws_on_non_2xx_responses() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/locked.csv"))
        .respond_with(ResponseTemplate::new(403).set_body_string("forbidden"))
        .mount(&server)
        .await;

    let fetch_file =
        fetch_file_over_wiremock(&server, SlackBotToken::from("xoxb-test-token")).await;
    let error = fetch_file(
        "https://files.slack.com/locked.csv?sig=PRIVATE".to_string(),
        None,
    )
    .await
    .expect_err("a non-2xx response should error");

    let message = error.to_string();
    assert!(message.contains("HTTP 403"), "message was: {message}");
    assert!(!message.contains("PRIVATE"), "message was: {message}");
    assert_slack_attachment_error(&*error, "Slack file fetch returned HTTP 403.");
}

/// The resolver raises a model-safe `EveAttachmentError` (eve `new EveAttachmentError({
/// adapterKind: "slack", kind: "resolver-threw", ... })`), so the harness shows its message.
fn assert_slack_attachment_error(error: &(dyn std::error::Error + 'static), expected: &str) {
    let error = error
        .downcast_ref::<adam_channel::attachment_error::EveAttachmentError>()
        .expect("slack resolver failures are EveAttachmentErrors");
    assert_eq!(
        error.kind,
        adam_channel::attachment_error::EveAttachmentErrorKind::ResolverThrew
    );
    assert_eq!(error.adapter_kind.as_deref(), Some("slack"));
    assert_eq!(error.message, expected);
}

/// eve: "rejects HTML returned for a private Slack file".
#[tokio::test]
async fn rejects_html_returned_for_a_private_slack_file() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/locked.png"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "<!DOCTYPE html><html><body>Slack sign in</body></html>",
            "text/html; charset=utf-8",
        ))
        .mount(&server)
        .await;

    let fetch_file =
        fetch_file_over_wiremock(&server, SlackBotToken::from("xoxb-test-token")).await;
    let error = fetch_file(
        "https://files.slack.com/locked.png?sig=PRIVATE".to_string(),
        None,
    )
    .await
    .expect_err("an HTML response should error");

    let message = error.to_string();
    assert!(message.contains("files:read"), "message was: {message}");
    assert!(message.contains("reinstall"), "message was: {message}");
    assert!(!message.contains("PRIVATE"), "message was: {message}");
    assert_slack_attachment_error(
        &*error,
        "Slack returned an HTML sign-in page instead of file bytes. The bot token may be missing the files:read scope. Add the scope, reinstall the Slack app, and retry.",
    );
}

// ---------------------------------------------------------------------------------------------
// collectInboundFileParts
// ---------------------------------------------------------------------------------------------

fn slack_file_json(
    id: &str,
    name: Option<&str>,
    mimetype: &str,
    url_private: &str,
) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    object.insert("id".to_string(), json!(id));
    if let Some(name) = name {
        object.insert("name".to_string(), json!(name));
    }
    object.insert("mimetype".to_string(), json!(mimetype));
    object.insert("url_private".to_string(), json!(url_private));
    serde_json::Value::Object(object)
}

fn thread_message_json(
    ts: &str,
    thread_ts: &str,
    user: &str,
    files: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    object.insert("type".to_string(), json!("message"));
    object.insert("ts".to_string(), json!(ts));
    object.insert("thread_ts".to_string(), json!(thread_ts));
    object.insert("text".to_string(), json!(""));
    object.insert("user".to_string(), json!(user));
    if let Some(files) = files {
        object.insert("files".to_string(), files);
    }
    serde_json::Value::Object(object)
}

/// Builds a `SlackThread` whose `refresh()` fetches `conversations.replies` from a `wiremock`
/// server, so `recent_messages()` starts empty and `refresh` is directly observable through the
/// server's request log — eve's test doubles inject `recentMessages` / `refresh` directly on a
/// fake object, which the Rust `SlackThread` does not allow from outside the crate. Bot user id
/// is fixed to `"U_BOT"`, matching this file's convention of authoring bot messages as user
/// `"U_BOT"` and human messages as `"U01"` for `is_me` classification.
async fn thread_with_recent_messages(
    messages: Vec<serde_json::Value>,
) -> (MockServer, SlackThread) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "messages": messages })),
        )
        .mount(&server)
        .await;

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some(SlackBotToken::from("xoxb-test")),
        bot_user_id: Some("U_BOT".to_string()),
        channel_id: "C01".to_string(),
        thread_ts: "1700000000.000001".to_string(),
        transport: test_transport(&server),
        ..Default::default()
    });
    (server, binding.thread)
}

/// A thread whose `conversations.replies` call fails at the Slack API level (`ok: false`), so
/// `SlackThread::refresh()` logs and swallows the error, leaving `recent_messages()` empty — the
/// Rust equivalent of eve's `refresh: vi.fn().mockRejectedValue(...)`.
async fn thread_with_failing_refresh() -> (MockServer, SlackThread) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": false, "error": "internal_error" })),
        )
        .mount(&server)
        .await;

    let binding = build_slack_binding(SlackBindingInput {
        bot_token: Some(SlackBotToken::from("xoxb-test")),
        bot_user_id: Some("U_BOT".to_string()),
        channel_id: "C01".to_string(),
        thread_ts: "1700000000.000001".to_string(),
        transport: test_transport(&server),
        ..Default::default()
    });
    (server, binding.thread)
}

fn mention_with_file() -> Vec<SlackAttachment> {
    vec![make_attachment(
        "F0",
        SlackFileKind::File,
        Some("https://files.slack.com/a/b/mention.csv"),
        Some("mention.csv"),
        Some("text/csv"),
        None,
    )]
}

#[tokio::test]
async fn returns_mention_attachments_without_refreshing_when_present() {
    let (server, thread) = thread_with_recent_messages(Vec::new()).await;

    let parts = collect_inbound_file_parts(&mention_with_file(), &thread, &default_policy()).await;

    assert_eq!(parts.len(), 1);
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("mock server tracks requests")
            .len(),
        0,
        "must not refresh when the mention already carries an attachment"
    );
}

#[tokio::test]
async fn reuses_fetched_thread_messages_when_the_mention_has_no_attachments() {
    let files = json!([slack_file_json(
        "F100",
        Some("earlier.csv"),
        "text/csv",
        "https://files.slack.com/a/b/earlier.csv"
    )]);
    let message = thread_message_json("1700000000.000002", "1700000000.000001", "U01", Some(files));
    let (server, thread) = thread_with_recent_messages(vec![message]).await;
    // eve's fake seeds `recentMessages` directly with no refresh call; the Rust `SlackThread`
    // only accepts data through a real `refresh()`, so this warms it the same way an earlier step
    // in turn processing (e.g. `load_thread_context_messages`) would have.
    thread.refresh().await;
    let requests_before_call = server
        .received_requests()
        .await
        .expect("mock server tracks requests")
        .len();
    assert_eq!(requests_before_call, 1);

    let parts = collect_inbound_file_parts(&[], &thread, &default_policy()).await;

    assert_eq!(parts.len(), 1);
    let (url, _, _) = expect_file_part(&parts[0]);
    assert_eq!(url.as_str(), "https://files.slack.com/a/b/earlier.csv");
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("mock server tracks requests")
            .len(),
        requests_before_call,
        "must not refresh again once recent_messages is already populated"
    );
}

#[tokio::test]
async fn skips_bot_authored_messages_when_scanning_recent_history() {
    let from_user_files = json!([slack_file_json(
        "F200",
        None,
        "text/csv",
        "https://files.slack.com/a/b/from-user.csv"
    )]);
    let from_bot_files = json!([slack_file_json(
        "F300",
        None,
        "text/csv",
        "https://files.slack.com/a/b/from-bot.csv"
    )]);
    let messages = vec![
        thread_message_json(
            "1700000000.000002",
            "1700000000.000001",
            "U01",
            Some(from_user_files),
        ),
        thread_message_json(
            "1700000000.000003",
            "1700000000.000001",
            "U_BOT",
            Some(from_bot_files),
        ),
    ];
    let (_server, thread) = thread_with_recent_messages(messages).await;

    let parts = collect_inbound_file_parts(&[], &thread, &default_policy()).await;

    assert_eq!(parts.len(), 1);
    let (url, _, _) = expect_file_part(&parts[0]);
    assert_eq!(url.as_str(), "https://files.slack.com/a/b/from-user.csv");
}

async fn assert_returns_empty_without_refreshing_when_uploads_disabled(policy: UploadPolicy) {
    let files = json!([slack_file_json(
        "F400",
        None,
        "text/csv",
        "https://files.slack.com/a/b/earlier.csv"
    )]);
    let message = thread_message_json("1700000000.000002", "1700000000.000001", "U01", Some(files));
    let (server, thread) = thread_with_recent_messages(vec![message]).await;

    let parts = collect_inbound_file_parts(&[], &thread, &policy).await;

    assert_eq!(parts, Vec::<UserContentPart>::new());
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("mock server tracks requests")
            .len(),
        0
    );
}

#[tokio::test]
async fn returns_empty_without_refreshing_when_uploads_are_disabled_disabled_literal() {
    assert_returns_empty_without_refreshing_when_uploads_disabled(disabled_policy()).await;
}

#[tokio::test]
async fn returns_empty_without_refreshing_when_uploads_are_disabled_max_bytes_0() {
    assert_returns_empty_without_refreshing_when_uploads_disabled(zero_bytes_policy()).await;
}

#[tokio::test]
async fn returns_empty_without_refreshing_when_uploads_are_disabled_empty_allowed_media_types() {
    assert_returns_empty_without_refreshing_when_uploads_disabled(empty_media_types_policy()).await;
}

#[tokio::test]
async fn drops_disabled_policy_inline_mention_attachments_at_the_per_file_check() {
    let (server, thread) = thread_with_recent_messages(Vec::new()).await;

    let parts = collect_inbound_file_parts(&mention_with_file(), &thread, &disabled_policy()).await;

    assert_eq!(parts, Vec::<UserContentPart>::new());
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("mock server tracks requests")
            .len(),
        0
    );
}

#[tokio::test]
async fn keeps_inline_mention_attachments_with_max_bytes_0_size_unknown_until_fetch() {
    let (server, thread) = thread_with_recent_messages(Vec::new()).await;

    let parts =
        collect_inbound_file_parts(&mention_with_file(), &thread, &zero_bytes_policy()).await;

    assert_eq!(parts.len(), 1);
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("mock server tracks requests")
            .len(),
        0
    );
}

#[tokio::test]
async fn returns_an_empty_array_when_refresh_throws() {
    let (_server, thread) = thread_with_failing_refresh().await;

    let parts = collect_inbound_file_parts(&[], &thread, &default_policy()).await;

    assert_eq!(parts, Vec::<UserContentPart>::new());
}

// ---------------------------------------------------------------------------------------------
// buildSlackTurnMessage
// ---------------------------------------------------------------------------------------------

#[test]
fn returns_the_raw_text_string_when_there_are_no_file_parts() {
    let result = build_slack_turn_message("hello world", Vec::new());
    assert_eq!(result, UserContent::text("hello world"));
}

#[test]
fn returns_a_user_content_array_when_there_are_file_parts() {
    let file_part = UserContentPart::File {
        data: FileData::Url(Url::parse("https://files.slack.com/a/b/cat.png").expect("valid url")),
        filename: Some("cat.png".to_string()),
        media_type: "image/png".to_string(),
        provider_options: None,
    };

    let result = build_slack_turn_message("check this image", vec![file_part.clone()]);

    match result {
        UserContent::Parts(parts) => {
            assert_eq!(parts.len(), 2);
            assert_eq!(
                parts[0],
                UserContentPart::Text {
                    text: "check this image".to_string(),
                    provider_options: None,
                }
            );
            assert_eq!(parts[1], file_part);
        }
        other => panic!("expected UserContent::Parts, got {other:?}"),
    }
}

#[test]
fn omits_text_part_when_text_is_empty() {
    let file_part = UserContentPart::File {
        data: FileData::Url(Url::parse("https://files.slack.com/a/b/cat.png").expect("valid url")),
        filename: Some("cat.png".to_string()),
        media_type: "image/png".to_string(),
        provider_options: None,
    };

    let result = build_slack_turn_message("", vec![file_part.clone()]);

    match result {
        UserContent::Parts(parts) => {
            assert_eq!(parts.len(), 1);
            assert_eq!(parts[0], file_part);
        }
        other => panic!("expected UserContent::Parts, got {other:?}"),
    }
}
