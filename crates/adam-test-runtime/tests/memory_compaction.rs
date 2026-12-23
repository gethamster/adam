//! Memory across a compaction, through the real turn step: a long conversation is compacted,
//! recalls its memory again, and goes on. A turn step stores a reference to the conversation, not
//! the conversation, and the identity of a compaction is read from that stored input.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::agent::{AgentDefinition, Compaction};
use adam_definitions::memory::{
    MemoryCompactionCompletedContext, MemoryDefinition, MemoryProvider, MemoryRecallMessage,
    MemoryRecallResult, MemoryScopeDefinition, MemoryTurnStartedContext, MemoryVisibility,
};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_model::mock_authored::MockAuthoredModel;
use adam_model::{LanguageModel, ModelRequest, ModelResult, ModelStream};
use adam_protocol::{DeliverPayload, RunMode, SendCommand, SessionCommand, UserContent};
use adam_test_runtime::{TestApp, TestRuntime, TestSession, events_of};
use parking_lot::Mutex;
use serde_json::Value;

const RECALLED: &str = "The person prefers short answers.";
const WINDOW: u64 = 4_000;

/// Recalls one line after a compaction, or fails every time.
struct CompactionMemory {
    fails: bool,
    recalls: Arc<AtomicUsize>,
}

impl MemoryProvider for CompactionMemory {
    fn recall_turn_started(
        &self,
        _context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn recall_compaction_completed(
        &self,
        _context: MemoryCompactionCompletedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        self.recalls.fetch_add(1, Ordering::SeqCst);
        let recalled = if self.fails {
            Err("the memory owner answered 500".into())
        } else {
            Ok(Some(vec![MemoryRecallMessage {
                id: Some("style".into()),
                content: RECALLED.into(),
            }]))
        };
        Box::pin(async move { recalled })
    }
    fn has_compaction_recall(&self) -> bool {
        true
    }
}

/// The authored mock model, keeping the last prompt it was sent.
struct RecordingModel {
    prompt: Arc<Mutex<String>>,
}

impl LanguageModel for RecordingModel {
    fn provider(&self) -> &str {
        "recording"
    }
    fn model_id(&self) -> &str {
        "recording"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        request: ModelRequest,
    ) -> futures::future::BoxFuture<'_, ModelResult<ModelStream>> {
        *self.prompt.lock() = format!("{:?}", request.messages);
        Box::pin(async { MockAuthoredModel::new("recording").stream(request).await })
    }
}

struct Fixture {
    runtime: TestRuntime,
    session: TestSession,
    recalls: Arc<AtomicUsize>,
    prompt: Arc<Mutex<String>>,
}

impl Fixture {
    async fn start(name: &str, fails: bool) -> Self {
        let recalls = Arc::new(AtomicUsize::new(0));
        let prompt = Arc::new(Mutex::new(String::new()));
        let definition = Arc::new(MemoryDefinition {
            description: None,
            namespace: None,
            provider: Arc::new(CompactionMemory {
                fails,
                recalls: recalls.clone(),
            }),
            scope: MemoryScopeDefinition::Static("person".into()),
            visibility: Some(MemoryVisibility::Session),
        });
        let memory = ProgrammaticAgentModule::default_export("memory/person.rs", move || {
            Ok(Export::Memory(definition.clone()))
        });
        let agent = AgentDefinition {
            default_tools: Some(false),
            model_context_window_tokens: Some(WINDOW),
            compaction: Some(Compaction {
                threshold_percent: Some(0.5),
                ..Default::default()
            }),
            ..AgentDefinition::new("openai/gpt-5.4")
        };
        let app = TestApp::named(name)
            .with_agent(agent)
            .with_model(Arc::new(RecordingModel {
                prompt: prompt.clone(),
            }))
            .with_module(memory);
        let runtime = TestRuntime::start(app).await;
        let message = RunInputMessage {
            message: Some(UserContent::text("Hello.")),
            ..Default::default()
        };
        let mut session = runtime
            .create_session(RunInput::new(
                ChannelAdapter::bare("http"),
                None,
                message,
                RunMode::Conversation,
            ))
            .await;
        answered(&session.next_turn().await);
        Self {
            runtime,
            session,
            recalls,
            prompt,
        }
    }

    async fn dispatch(&mut self, command: SessionCommand) -> Vec<Value> {
        self.runtime
            .runtime
            .dispatch_session(&self.session.session_id, command)
            .await
            .expect("the session accepts the command");
        self.session.next_turn().await
    }

    async fn say(&mut self, text: &str) -> Vec<Value> {
        let payload = DeliverPayload {
            message: Some(UserContent::text(text)),
            ..Default::default()
        };
        self.dispatch(SessionCommand::Send(SendCommand {
            payload,
            ..Default::default()
        }))
        .await
    }

    /// Fills the window, so the next turn has to compact before its model call.
    async fn compact_by_length(&mut self) -> Vec<Value> {
        self.say(&"A long message about the plan. ".repeat(300))
            .await
    }

    async fn stop(self) {
        self.session.cancel().await;
        self.runtime.shutdown().await;
    }
}

fn answered(turn: &[Value]) {
    assert_eq!(events_of(turn, "turn.completed").len(), 1, "{turn:#?}");
    assert_eq!(turn.last().expect("an event")["type"], "session.waiting");
}

#[tokio::test]
async fn a_long_conversation_recalls_its_memory_after_compaction() {
    let mut fixture = Fixture::start("memory-compaction", false).await;

    let turn = fixture.compact_by_length().await;

    answered(&turn);
    assert!(!events_of(&turn, "compaction.completed").is_empty());
    assert!(fixture.recalls.load(Ordering::SeqCst) > 0);
    assert!(fixture.prompt.lock().contains(RECALLED));
    answered(&fixture.say("Next.").await);
    fixture.stop().await;
}

#[tokio::test]
async fn a_long_conversation_goes_on_when_the_recall_after_compaction_fails() {
    let mut fixture = Fixture::start("memory-compaction-failure", true).await;

    let turn = fixture.compact_by_length().await;

    answered(&turn);
    assert!(!events_of(&turn, "compaction.completed").is_empty());
    assert!(!fixture.prompt.lock().contains(RECALLED));
    answered(&fixture.say("Next.").await);
    fixture.stop().await;
}

#[tokio::test]
async fn a_requested_compaction_recalls_memory_and_keeps_the_session() {
    let mut fixture = Fixture::start("memory-compaction-manual", false).await;

    let events = fixture.dispatch(SessionCommand::Compact).await;

    assert_eq!(events.last().expect("an event")["type"], "session.waiting");
    assert_eq!(events_of(&events, "compaction.completed").len(), 1);
    assert_eq!(fixture.recalls.load(Ordering::SeqCst), 1);
    answered(&fixture.say("Next.").await);
    assert!(fixture.prompt.lock().contains(RECALLED));
    fixture.stop().await;
}
