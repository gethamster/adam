//! Real native Slack HTTP calls through the compiled adapter's final-reply boundary.
use super::*;
use crate::reply_delivery::{SlackCompletedReply, post_completed_slack_reply};
use crate::slack_channel::SlackChannelEvents;
use adam_channel::adapter::{ChannelAdapter, call_adapter_event_handler};
use adam_channel::adapter_context::AdapterContext;
use adam_protocol::{DeliverPayload, StreamEventBody, UserContent};
use pretty_assertions::assert_eq;
use std::collections::{HashMap, VecDeque};

const PRIVATE_ANSWER: &str = "PRIVATE_FINAL_ANSWER_SENTINEL";

async fn reply_server(errors: &[(&str, &[&str])]) -> MockServer {
    let server = MockServer::start().await;
    let errors: Arc<Mutex<HashMap<String, VecDeque<String>>>> = Arc::new(Mutex::new(
        errors
            .iter()
            .map(|(op, codes)| ((*op).into(), codes.iter().map(|s| (*s).into()).collect()))
            .collect(),
    ));
    let origin = server.uri();
    Mock::given(method("POST"))
        .respond_with(move |request: &Request| {
            let operation = request
                .url
                .path()
                .strip_prefix("/api/")
                .unwrap_or(request.url.path());
            if let Some(code) = errors
                .lock()
                .get_mut(operation)
                .and_then(VecDeque::pop_front)
            {
                if code == "http500" {
                    return ResponseTemplate::new(500)
                        .set_body_json(json!({"error":"msg_too_long"}));
                }
                return ResponseTemplate::new(200)
                    .set_body_json(json!({"ok":false,"error":code,"echo":PRIVATE_ANSWER}));
            }
            if operation == "files.getUploadURLExternal" {
                ResponseTemplate::new(200).set_body_json(
                    json!({"ok":true,"file_id":"F1","upload_url":format!("{origin}/upload/F1")}),
                )
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({"ok":true,"ts":"1700000001.000001"}))
            }
        })
        .mount(&server)
        .await;
    server
}

fn reply_adapter(
    server: &MockServer,
    render: Option<SlackEventHandler<MessageCompletedData>>,
) -> (ChannelAdapter, AdapterContext) {
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("xoxb-test")),
            ..Default::default()
        },
        transport: test_transport(server),
        clock: crate::testing::fixed_clock(),
        events: SlackChannelEvents {
            message_completed: render,
            ..Default::default()
        },
        ..Default::default()
    });
    compiled_adapter_context(&channel)
}

async fn complete(adapter: &ChannelAdapter, ctx: &AdapterContext, answer: &str) {
    let event = StreamEventBody::MessageCompleted(MessageCompletedData {
        finish_reason: AssistantStepFinishReason::Stop,
        message: Some(answer.into()),
        sequence: 0,
        step_index: 0,
        turn_id: "t1".into(),
    });
    adam_context::scoped(
        ctx.ctx.clone(),
        call_adapter_event_handler(adapter, &event, ctx),
    )
    .await
    .unwrap();
}

async fn operations(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| {
            r.url
                .path()
                .strip_prefix("/api/")
                .unwrap_or(r.url.path())
                .to_string()
        })
        .collect()
}

async fn uploaded(server: &MockServer) -> Vec<Vec<u8>> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == "/upload/F1")
        .map(|r| r.body.clone())
        .collect()
}

#[derive(Clone)]
struct CapturedLogs(Arc<Mutex<Vec<String>>>);
struct Fields<'a>(&'a mut String);
impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        write!(self.0, " {}={value:?}", field.name()).unwrap();
    }
}
impl tracing::Subscriber for CapturedLogs {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().starts_with("adam_channel")
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut text = String::new();
        event.record(&mut Fields(&mut text));
        self.0.lock().push(text);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
fn capture_logs() -> (
    tracing::subscriber::DefaultGuard,
    tracing::Dispatch,
    Arc<Mutex<Vec<String>>>,
) {
    // Avoid caching a parallel uncaptured thread's callsite interest in tracing's single-dispatch fast path.
    let witness = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Arc::new(Mutex::new(Vec::new()));
    (
        tracing::subscriber::set_default(CapturedLogs(logs.clone())),
        witness,
        logs,
    )
}

#[tokio::test]
async fn known_payload_refusals_fall_back_to_unchanged_snippets_without_answer_logs() {
    let (_capture, _witness, logs) = capture_logs();
    for code in [
        "invalid_blocks",
        "invalid_blocks_format",
        "msg_blocks_too_long",
        "msg_blocks_too_many",
        "msg_too_long",
    ] {
        let server = reply_server(&[("chat.postMessage", &[code])]).await;
        let (adapter, ctx) = reply_adapter(&server, None);
        complete(&adapter, &ctx, PRIVATE_ANSWER).await;
        assert_eq!(
            operations(&server).await,
            vec![
                "chat.postMessage",
                "files.getUploadURLExternal",
                "/upload/F1",
                "files.completeUploadExternal"
            ]
        );
        assert_eq!(
            uploaded(&server).await,
            vec![PRIVATE_ANSWER.as_bytes().to_vec()]
        );
        assert!(
            ctx.state
                .lock()
                .get("undeliveredReplyErrorId")
                .is_none_or(JsonValue::is_null)
        );
    }
    let logs = logs.lock().join("\n");
    assert!(logs.contains("fallback=\"snippet\""), "{logs}");
    assert!(!logs.contains(PRIVATE_ANSWER));
}

#[tokio::test]
async fn authored_blocks_fall_back_only_to_the_markdown_the_caller_supplied() {
    let server = reply_server(&[("chat.postMessage", &["invalid_blocks", "msg_too_long"])]).await;
    let render: SlackEventHandler<MessageCompletedData> = Arc::new(|_, channel, _| {
        Box::pin(async move {
            post_completed_slack_reply(
                &channel.channel,
                SlackCompletedReply::Blocks {
                    markdown: "caller-redacted reply".into(),
                    blocks: vec![
                        json!({"type":"section","text":{"type":"mrkdwn","text":"caller blocks"}}),
                    ],
                    text: None,
                },
            )
            .await
        })
    });
    let (adapter, ctx) = reply_adapter(&server, Some(render));
    complete(&adapter, &ctx, PRIVATE_ANSWER).await;
    assert_eq!(
        operations(&server).await,
        vec![
            "chat.postMessage",
            "chat.postMessage",
            "files.getUploadURLExternal",
            "/upload/F1",
            "files.completeUploadExternal"
        ]
    );
    let posts = requests_to(&server, "chat.postMessage").await;
    assert!(posts[0]["blocks"].is_array());
    assert_eq!(posts[1]["markdown_text"], "caller-redacted reply");
    assert_eq!(
        uploaded(&server).await,
        vec![b"caller-redacted reply".to_vec()]
    );
    for request in server.received_requests().await.unwrap() {
        assert!(!String::from_utf8_lossy(&request.body).contains(PRIVATE_ANSWER));
    }
}

#[tokio::test]
async fn long_replies_upload_without_an_inline_attempt_and_missing_scope_gets_only_a_notice() {
    let (_capture, _witness, logs) = capture_logs();
    let long = format!(
        "{PRIVATE_ANSWER}{}",
        "x".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH)
    );
    let server = reply_server(&[]).await;
    let (adapter, ctx) = reply_adapter(&server, None);
    complete(&adapter, &ctx, &long).await;
    assert_eq!(
        operations(&server).await,
        vec![
            "files.getUploadURLExternal",
            "/upload/F1",
            "files.completeUploadExternal"
        ]
    );
    assert_eq!(uploaded(&server).await, vec![long.as_bytes().to_vec()]);
    let server = reply_server(&[("files.getUploadURLExternal", &["missing_scope"])]).await;
    let (adapter, ctx) = reply_adapter(&server, None);
    complete(&adapter, &ctx, &long).await;
    assert_eq!(
        operations(&server).await,
        vec!["files.getUploadURLExternal", "chat.postMessage"]
    );
    assert_notice(&server, &ctx).await;
    assert!(!logs.lock().join("\n").contains(PRIVATE_ANSWER));
}

async fn assert_notice(server: &MockServer, ctx: &AdapterContext) -> String {
    let id = ctx.state.lock()["undeliveredReplyErrorId"]
        .as_str()
        .unwrap()
        .to_string();
    uuid::Uuid::parse_str(&id).unwrap();
    let posts = requests_to(server, "chat.postMessage").await;
    let notice = posts.last().unwrap()["markdown_text"].as_str().unwrap();
    assert!(notice.contains(&id));
    assert!(!notice.contains(PRIVATE_ANSWER));
    assert!(notice.contains("Please ask me to resend it."));
    id
}

#[tokio::test]
async fn unknown_api_or_transport_outcomes_never_resend_answer_content() {
    let (_capture, _witness, logs) = capture_logs();
    for code in [
        "not_in_channel",
        "ratelimited",
        "msg_too_longish",
        "http500",
    ] {
        let server = reply_server(&[("chat.postMessage", &[code])]).await;
        let (adapter, ctx) = reply_adapter(&server, None);
        complete(&adapter, &ctx, PRIVATE_ANSWER).await;
        assert_eq!(
            operations(&server).await,
            vec!["chat.postMessage", "chat.postMessage"]
        );
        let posts = requests_to(&server, "chat.postMessage").await;
        assert_eq!(posts[0]["markdown_text"], PRIVATE_ANSWER);
        assert_notice(&server, &ctx).await;
        assert!(uploaded(&server).await.is_empty());
    }
    assert!(!logs.lock().join("\n").contains(PRIVATE_ANSWER));
}

#[tokio::test]
async fn renderer_and_notice_failures_keep_a_one_shot_model_note_without_logging_the_answer() {
    let (_capture, _witness, logs) = capture_logs();
    for notice_fails in [false, true] {
        let errors = if notice_fails {
            vec![("chat.postMessage", vec!["channel_not_found"])]
        } else {
            vec![]
        };
        let borrowed: Vec<(&str, &[&str])> = errors
            .iter()
            .map(|(op, codes)| (*op, codes.as_slice()))
            .collect();
        let server = reply_server(&borrowed).await;
        let render: SlackEventHandler<MessageCompletedData> = Arc::new(|_, _, _| {
            Box::pin(async {
                Err(format!("renderer failed while formatting {PRIVATE_ANSWER}").into())
            })
        });
        let (adapter, ctx) = reply_adapter(&server, Some(render));
        complete(&adapter, &ctx, PRIVATE_ANSWER).await;
        assert_eq!(operations(&server).await, vec!["chat.postMessage"]);
        let id = assert_notice(&server, &ctx).await;
        let callback = DeliverPayload {
            context: Some(vec!["callback context".into()]),
            ..Default::default()
        };
        adam_context::scoped(ctx.ctx.clone(), adapter.behavior.deliver(&callback, &ctx))
            .await
            .unwrap();
        assert_eq!(ctx.state.lock()["undeliveredReplyErrorId"], id);
        let payload = DeliverPayload {
            message: Some(UserContent::text("Hello?")),
            context: Some(vec!["existing thread context".into()]),
            ..Default::default()
        };
        let input = adam_context::scoped(ctx.ctx.clone(), adapter.behavior.deliver(&payload, &ctx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(input.message, payload.message);
        let context = input.context.unwrap();
        assert!(context[0].contains(&id));
        assert!(context[0].contains("The user has not seen it."));
        assert_eq!(context[1], "existing thread context");
        assert!(ctx.state.lock()["undeliveredReplyErrorId"].is_null());
        let after = adam_context::scoped(
            ctx.ctx.clone(),
            adapter.behavior.deliver(
                &DeliverPayload {
                    message: Some(UserContent::text("And now?")),
                    ..Default::default()
                },
                &ctx,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(after.context.is_none());
    }
    let logs = logs.lock().join("\n");
    assert!(logs.contains("final reply was not delivered to Slack"));
    assert!(logs.contains("undelivered reply notice failed"));
    assert!(!logs.contains(PRIVATE_ANSWER));
    assert!(!logs.contains("renderer failed while formatting"));
}

#[tokio::test]
async fn nonfinal_events_and_native_boundary_failures_keep_their_original_control() {
    let server = reply_server(&[]).await;
    let render: SlackEventHandler<MessageCompletedData> =
        Arc::new(|_, _, _| Box::pin(async { Err("ordinary renderer failure".into()) }));
    let (adapter, ctx) = reply_adapter(&server, Some(render));
    for (message, reason) in [
        (
            Some("tool narration".into()),
            AssistantStepFinishReason::ToolCalls,
        ),
        (None, AssistantStepFinishReason::Stop),
    ] {
        let event = StreamEventBody::MessageCompleted(MessageCompletedData {
            message,
            finish_reason: reason,
            sequence: 0,
            step_index: 0,
            turn_id: "t1".into(),
        });
        assert!(
            adam_context::scoped(ctx.ctx.clone(), adapter.behavior.on_event(&event, &ctx))
                .await
                .is_err()
        );
    }
    assert!(operations(&server).await.is_empty());
    let render: SlackEventHandler<MessageCompletedData> = Arc::new(|_, _, _| {
        Box::pin(async {
            Err(Box::new(adam_channel::adapter::ChannelBoundaryError::new(
                "trusted boundary did not settle",
            )) as BoxError)
        })
    });
    let (adapter, ctx) = reply_adapter(&server, Some(render));
    let event = StreamEventBody::MessageCompleted(MessageCompletedData {
        message: Some(PRIVATE_ANSWER.into()),
        finish_reason: AssistantStepFinishReason::Stop,
        sequence: 0,
        step_index: 0,
        turn_id: "t1".into(),
    });
    assert!(
        adam_context::scoped(
            ctx.ctx.clone(),
            call_adapter_event_handler(&adapter, &event, &ctx)
        )
        .await
        .is_err()
    );
    assert!(operations(&server).await.is_empty());
}
