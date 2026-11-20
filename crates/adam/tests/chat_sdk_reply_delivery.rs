//! Actual compiled Chat channel -> file-backed Session -> streamed adapter failure -> next model.
//! This target installs one app and uses no external provider or Chat service.
#![cfg(feature = "channel-chat-sdk")]
#![allow(clippy::disallowed_methods)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_channel::session::{
    SessionDeliveryOptions, SessionHandleMetadata, SessionSendOptions, create_attach_session_fn,
};
use adam_channel_chat::{ChatSdkChannelConfig, chat_channel};
use adam_chat_adapter::{
    AdapterPostableMessage, ChannelVisibility, MemoryState, SerializedThread, TestAdapter,
};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::{BoxFuture, Export};
use adam_model::{
    LanguageModel, MockModel, MockModelResponse, ModelRequest, ModelResult, ModelStream,
    ModelStreamPart,
};
use adam_protocol::{ModelMessage, RunMode, UserContent, UserMessageContent};
use adam_test_runtime::{TestApp, TestRuntime};
use futures::{FutureExt, StreamExt};
use serde_json::{Value, json};

const THREAD: &str = "test:C01:1700000000.000001";
const FIRST_INPUT: &str = "FIRST-HUMAN";
const FIRST_ANSWER: &str = "FIRST-ANSWER-CONTENT-THAT-MUST-NOT-BE-REPOSTED";
const NEXT_INPUT: &str = "NEXT-HUMAN";
const THIRD_INPUT: &str = "THIRD-HUMAN";

/// Keep MockModel's actual request/response path, splitting only its first text stream delta.
/// The channel must handle a real partial anchor followed by the adapter's failed edit.
struct ChunkedMock {
    inner: MockModel,
    requests: Mutex<Vec<ModelRequest>>,
}

impl ChunkedMock {
    fn new() -> Self {
        Self {
            inner: MockModel::respond(|request| match request.last_user_message.as_deref() {
                Some(FIRST_INPUT) => MockModelResponse::from(FIRST_ANSWER),
                Some(NEXT_INPUT) => MockModelResponse::from("NEXT-ANSWER"),
                Some(THIRD_INPUT) => MockModelResponse::from("THIRD-ANSWER"),
                other => panic!("unexpected real provider input: {other:?}"),
            }),
            requests: Mutex::default(),
        }
    }
}

impl LanguageModel for ChunkedMock {
    fn provider(&self) -> &str {
        self.inner.provider()
    }
    fn model_id(&self) -> &str {
        self.inner.model_id()
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let first = {
            let mut requests = self.requests.lock().unwrap();
            let first = requests.is_empty();
            requests.push(request.clone());
            first
        };
        Box::pin(async move {
            let stream = self.inner.stream(request).await?;
            Ok(Box::pin(stream.flat_map(move |part| {
                let parts = match part {
                    Ok(ModelStreamPart::TextDelta { id, delta }) if first => {
                        assert_eq!(delta, FIRST_ANSWER);
                        vec![
                            Ok(ModelStreamPart::TextDelta {
                                id: id.clone(),
                                delta: "FIRST-".into(),
                            }),
                            Ok(ModelStreamPart::TextDelta {
                                id,
                                delta: delta["FIRST-".len()..].to_owned(),
                            }),
                        ]
                    }
                    other => vec![other],
                };
                futures::stream::iter(parts)
            })) as ModelStream)
        })
    }
}

fn message_text(message: &ModelMessage) -> Option<&str> {
    match message {
        ModelMessage::User {
            content: UserMessageContent::Text(text),
            ..
        } => Some(text),
        _ => None,
    }
}

fn notice_count(request: &ModelRequest, error_id: &str) -> usize {
    request
        .messages
        .iter()
        .filter_map(message_text)
        .filter(|text| {
            text.starts_with("Your previous reply was not delivered to this chat")
                && text.contains(error_id)
        })
        .count()
}

async fn committed_channel_state(runtime: &TestRuntime, id: &str, completed_turns: usize) -> Value {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let steps = runtime.steps(id).await;
            let completed: Vec<_> = steps
                .iter()
                .filter(|step| {
                    step.step_name == "turnStep"
                        && step.status == adam_workflow::StepStatus::Completed
                })
                .collect();
            if completed.len() < completed_turns {
                tokio::task::yield_now().await;
                continue;
            }
            let output = completed
                .last()
                .unwrap()
                .output
                .as_ref()
                .expect("the actual completed turn committed a serializable output");
            let output = output.get("ok").unwrap_or(output);
            let channel = &output["serializedContext"]["eve.channel"];
            assert_eq!(channel["kind"], "channel:chat");
            assert_eq!(channel["state"]["thread"]["id"], THREAD);
            // The owning step's real serialized channel is a durable JSON round trip, not fixture state.
            return serde_json::from_slice(&serde_json::to_vec(&channel["state"]).unwrap())
                .unwrap();
        }
    })
    .await
    .expect("the native turn step must commit after its public waiting event")
}

fn assert_completed(events: &[Value]) {
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "turn.completed")
            .count(),
        1
    );
    assert!(!events.iter().any(|event| matches!(
        event["type"].as_str(),
        Some("turn.failed" | "session.failed")
    )));
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "session.waiting")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_failed_chat_edit_finishes_turn_without_repost_and_notes_the_next_input_once() {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("session.sqlite"))
            .await
            .unwrap(),
    );
    let model = Arc::new(ChunkedMock::new());
    let adapter = Arc::new(TestAdapter::new("test"));
    *adapter.edit_error.lock() = Some("editMessage");
    let mut config = ChatSdkChannelConfig::new("bot", Arc::new(MemoryState::new()));
    config.adapters.insert("test".into(), adapter.clone());
    config.streaming_edit_interval_ms = Some(0);
    let channel = chat_channel(config).channel;
    let app = TestApp::named("chat-reply-delivery")
        .with_model(model.clone())
        .with_store({
            let sqlite = sqlite.clone();
            move |_| sqlite
        })
        .with_module(ProgrammaticAgentModule::default_export(
            "channels/chat.rs",
            move || Ok(Export::Channel(channel.clone())),
        ));
    let runtime = TestRuntime::start(app).await;
    let bundle = runtime.bundle().await;
    let compiled = bundle
        .node
        .channels
        .iter()
        .find(|channel| channel.name == "chat")
        .expect("the compiled native Chat channel owns these events");
    let mut thread = SerializedThread::new("test", "C01", THREAD);
    thread.channel_visibility = Some(ChannelVisibility::Workspace);
    let state = json!({"thread":thread}).as_object().unwrap().clone();
    let channel = compiled.adapter.as_ref().unwrap().merge_state(&state);
    let mut session = runtime
        .create_session(RunInput {
            channel_name: Some("chat".into()),
            ..RunInput::new(
                channel,
                None,
                RunInputMessage {
                    message: Some(UserContent::text(FIRST_INPUT)),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await;
    let outcome = std::panic::AssertUnwindSafe(async {
        let first = session.next_turn().await;
        assert_completed(&first);
        assert_eq!(model.requests.lock().unwrap().len(), 1);
        let posted = adapter.posted();
        assert_eq!(posted.len(), 2, "one cut-off anchor and one notice only");
        assert_eq!(
            posted[0].message,
            AdapterPostableMessage::markdown("FIRST-")
        );
        assert_eq!(posted[0].thread_id, THREAD);
        assert!(
            adapter.edited().is_empty(),
            "no edit landed at the provider"
        );
        let notice = serde_json::to_string(&posted[1].message).unwrap();
        assert!(notice.contains("couldn't deliver my answer in this chat"));
        assert!(!notice.contains(FIRST_ANSWER));
        assert!(
            posted
                .iter()
                .all(|post| post.message != AdapterPostableMessage::markdown(FIRST_ANSWER))
        );
        let saved = committed_channel_state(&runtime, &session.session_id, 1).await;
        assert_eq!(saved["editSupported"], false);
        assert!(saved["anchorMessageId"].is_null());
        let error_id = saved["undeliveredReplyErrorId"]
            .as_str()
            .expect("failure is retained in the actual committed native channel state")
            .to_owned();
        assert!(!error_id.is_empty());
        assert!(notice.contains(&error_id));
        assert_eq!(
            notice_count(&model.requests.lock().unwrap()[0], &error_id),
            0
        );

        let attach =
            create_attach_session_fn(runtime.runtime.clone(), SessionHandleMetadata::default());
        let handle = attach(&session.session_id);
        handle
            .send(
                NEXT_INPUT,
                SessionSendOptions {
                    delivery: SessionDeliveryOptions {
                        context: Some(vec!["EXISTING-NEXT-CONTEXT".into()]),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let second = session.next_turn().await;
        assert_completed(&second);
        {
            let requests = model.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(notice_count(&requests[1], &error_id), 1);
            let text: Vec<_> = requests[1]
                .messages
                .iter()
                .filter_map(message_text)
                .collect();
            let note = text
                .iter()
                .position(|text| text.contains(&error_id))
                .unwrap();
            let prior = text
                .iter()
                .position(|text| *text == "EXISTING-NEXT-CONTEXT")
                .unwrap();
            let human = text.iter().position(|text| *text == NEXT_INPUT).unwrap();
            assert!(
                note < prior && prior < human,
                "one-shot note prepends existing context and preserves human input"
            );
        }
        assert!(
            committed_channel_state(&runtime, &session.session_id, 2).await["undeliveredReplyErrorId"]
                .is_null()
        );
        assert_eq!(
            adapter.posted().len(),
            3,
            "next answer posts once after edits are disabled"
        );

        handle
            .send(THIRD_INPUT, SessionSendOptions::default())
            .await
            .unwrap();
        let third = session.next_turn().await;
        assert_completed(&third);
        let requests = model.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        // Context instructions are retained in conversation history. One-shot delivery means
        // no additional copy is prepended; it does not erase the earlier truthful history.
        assert_eq!(notice_count(&requests[2], &error_id), 1);
        assert_eq!(
            requests[2]
                .messages
                .iter()
                .filter_map(message_text)
                .filter(|text| *text == THIRD_INPUT)
                .count(),
            1
        );
        assert_eq!(adapter.posted().len(), 4);
        assert_eq!(
            adapter
                .posted()
                .iter()
                .filter(|post| serde_json::to_string(&post.message)
                    .unwrap()
                    .contains("couldn't deliver my answer in this chat"))
                .count(),
            1
        );
    })
    .catch_unwind()
    .await;
    runtime.shutdown().await;
    sqlite.pool().close().await;
    if let Err(error) = outcome {
        let retained = directory.keep();
        eprintln!("QUIESCENT_FAILED_CHAT_SQLITE {}", retained.display());
        std::panic::resume_unwind(error);
    }
}
