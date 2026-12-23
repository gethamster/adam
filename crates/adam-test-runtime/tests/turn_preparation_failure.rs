//! What an agent does before each model call can fail once: choosing the model, or writing the
//! agent's own files to its sandbox. Only that turn fails, also when a tool of the turn already
//! acted. The person reads what failed and that they can send a message to continue. The next
//! message is answered from the same history, so the agent does not act twice.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::agent::{AgentDefinition, ModelSelection, StaticModel};
use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::skill::{DynamicSkillResult, SkillDefinition};
use adam_definitions::tool::{ToolContext, ToolDefinition, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_model::mock_authored::MockAuthoredModel;
use adam_model::{LanguageModel, ModelRequest, ModelResult, ModelStream};
use adam_protocol::{DeliverPayload, RunMode, SendCommand, SessionCommand, UserContent};
use adam_test_runtime::{MemorySandboxBackend, TestApp, TestRuntime, TestSession};
use parking_lot::Mutex;
use serde_json::{Value, json};

const NEXT: &str = "The work done before the call stands. Send a message to continue.";
const TOOL: &str = "open_ticket";
const OPENED: &str = "Ticket 4711 is open.";

/// The authored mock model, keeping the last prompt it was sent.
struct RecordingModel(Arc<Mutex<String>>);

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
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        *self.0.lock() = format!("{:?}", request.messages);
        Box::pin(async { MockAuthoredModel::new("recording").stream(request).await })
    }
}

/// A tool that acts once for each call: it counts, and then lets `then` break the next step.
fn open_ticket(
    opened: Arc<AtomicUsize>,
    then: impl Fn() + Send + Sync + 'static,
) -> ToolDefinition {
    let schema = json!({ "additionalProperties": false, "properties": {}, "type": "object" });
    ToolDefinition::new(
        "Opens a ticket.",
        schema.as_object().cloned().unwrap_or_default(),
        Arc::new(move |_input, _context: Arc<dyn ToolContext>| {
            opened.fetch_add(1, Ordering::SeqCst);
            then();
            Box::pin(async { Ok(ToolOutcome::Value(json!(OPENED))) })
        }),
    )
}

/// An agent whose model is chosen for each call. The choice fails while `failures` is not 0.
fn chosen_model(failures: Arc<AtomicUsize>) -> AgentDefinition {
    let mut agent = AgentDefinition::new("openai/gpt-5.4");
    agent.model = DynamicDefinition::new(Arc::new(move |_| {
        let fails = failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        Box::pin(async move {
            if fails {
                return Err("settings at 10.0.0.7 answered 500".into());
            }
            Ok(ModelSelection {
                model_context_window_tokens: Some(200_000),
                ..ModelSelection::from(StaticModel::from("openai/gpt-5.4"))
            })
        }) as BoxFuture<'static, Result<ModelSelection, BoxError>>
    }))
    .with_key_prefix("test-model")
    .into();
    agent
}

/// One skill, written to the sandbox before each model call.
fn guidance() -> ProgrammaticAgentModule {
    let definition = Arc::new(DynamicDefinition::new(Arc::new(|_| {
        Box::pin(async {
            let skill = SkillDefinition {
                description: "Team guidance".into(),
                license: None,
                markdown: "Be kind.".into(),
                metadata: None,
                files: None,
            };
            Ok(DynamicSkillResult::Map(BTreeMap::from([(
                "team-guidance".to_string(),
                skill,
            )])))
        }) as BoxFuture<'static, Result<DynamicSkillResult, BoxError>>
    })));
    ProgrammaticAgentModule::default_export("skills/team.rs", move || {
        Ok(Export::DynamicSkills(definition.clone()))
    })
}

async fn first_message(runtime: &TestRuntime, text: &str) -> TestSession {
    let message = RunInputMessage {
        message: Some(UserContent::text(text)),
        ..Default::default()
    };
    runtime
        .create_session(RunInput::new(
            ChannelAdapter::bare("http"),
            None,
            message,
            RunMode::Conversation,
        ))
        .await
}

async fn send(runtime: &TestRuntime, session: &mut TestSession, text: &str) -> Vec<Value> {
    let payload = DeliverPayload {
        message: Some(UserContent::text(text)),
        ..Default::default()
    };
    let send = SessionCommand::Send(SendCommand {
        payload,
        ..Default::default()
    });
    runtime
        .runtime
        .dispatch_session(&session.session_id, send)
        .await
        .expect("the session takes the message");
    session.next_turn().await
}

fn kinds(events: &[Value]) -> Vec<&str> {
    events.iter().filter_map(|e| e["type"].as_str()).collect()
}

/// The turn failed once, in plain words, and the session waits for the next message.
fn failed_plainly(events: &[Value], code: &str, reason: &str) {
    let kinds = kinds(events);
    assert!(
        kinds.ends_with(&["step.failed", "turn.failed", "session.waiting"]),
        "{kinds:?}"
    );
    let failed = events.iter().find(|e| e["type"] == "turn.failed").unwrap();
    let failure = &failed["data"]["failure"];
    assert_eq!(failure["code"], code);
    assert_eq!(failure["reason"], reason);
    assert_eq!(failure["next"], NEXT);
    assert_eq!(failure["effect"], "none");
    assert_eq!(failure["retryable"], true);
    assert!(failed["data"]["details"]["errorId"].is_string());
}

fn answered(events: &[Value]) {
    let kinds = kinds(events);
    assert!(kinds.contains(&"message.completed"), "{kinds:?}");
    assert!(
        kinds.ends_with(&["turn.completed", "session.waiting"]),
        "{kinds:?}"
    );
}

async fn still_open(runtime: &TestRuntime, session: &TestSession) {
    let run = runtime.engine.get_run(&session.session_id);
    assert!(!run.status().await.unwrap().is_terminal());
}

#[tokio::test]
async fn a_failed_model_choice_fails_only_its_turn() {
    let failures = Arc::new(AtomicUsize::new(0));
    let app = TestApp::named("model-choice").with_agent(chosen_model(failures.clone()));
    let runtime = TestRuntime::start(app).await;
    let mut session = first_message(&runtime, "Hello.").await;
    answered(&session.next_turn().await);

    failures.store(1, Ordering::SeqCst);
    let failed = send(&runtime, &mut session, "Again.").await;
    assert_eq!(failures.load(Ordering::SeqCst), 0);
    let reason = "The model for this conversation could not be chosen.";
    failed_plainly(&failed, "model_choice_failed", reason);
    still_open(&runtime, &session).await;
    answered(&send(&runtime, &mut session, "Again.").await);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_failed_model_choice_on_the_first_message_keeps_the_session() {
    let app = TestApp::named("model-choice-first")
        .with_agent(chosen_model(Arc::new(AtomicUsize::new(1))));
    let runtime = TestRuntime::start(app).await;
    let mut session = first_message(&runtime, "Hello.").await;
    let failed = session.next_turn().await;
    let reason = "The model for this conversation could not be chosen.";
    failed_plainly(&failed, "model_choice_failed", reason);
    answered(&send(&runtime, &mut session, "Hello again.").await);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_refused_sandbox_write_fails_only_its_turn() {
    let app = TestApp::named("sandbox-write").with_module(guidance());
    let runtime = TestRuntime::start(app).await;
    let mut session = first_message(&runtime, "Hello.").await;
    answered(&session.next_turn().await);

    runtime.sandbox.refuse_writes(1);
    let failed = send(&runtime, &mut session, "Again.").await;
    assert_eq!(runtime.sandbox.refused_writes_left(), 0);
    let reason = "The agent could not write its working files to its sandbox.";
    failed_plainly(&failed, "sandbox_files_not_written", reason);
    // The address in the sandbox's own error stays in the log.
    assert!(!json!(failed).to_string().contains("10.0.0.7"));
    still_open(&runtime, &session).await;
    answered(&send(&runtime, &mut session, "Again.").await);
    runtime.shutdown().await;
}

/// The turn's second step fails after its tool acted. The next message is answered from a
/// history with the first message and the tool's result, and the tool does not run again.
async fn goes_on_after_the_tool(
    runtime: &TestRuntime,
    prompt: &Mutex<String>,
    opened: &AtomicUsize,
    (code, reason): (&str, &str),
) {
    let mut session = first_message(runtime, &format!("Use the {TOOL} tool.")).await;
    let failed = session.next_turn().await;
    failed_plainly(&failed, code, reason);
    assert!(kinds(&failed).contains(&"action.result"), "{failed:#?}");
    assert_eq!(opened.load(Ordering::SeqCst), 1);
    assert!(!prompt.lock().contains(OPENED), "the second call was made");
    still_open(runtime, &session).await;

    answered(&send(runtime, &mut session, "Continue.").await);
    let prompt = prompt.lock().clone();
    for kept in [
        format!("Use the {TOOL} tool.").as_str(),
        OPENED,
        "Continue.",
    ] {
        assert_eq!(prompt.matches(kept).count(), 1, "{kept}: {prompt}");
    }
    assert_eq!(opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failed_model_choice_after_a_tool_does_not_repeat_the_tool() {
    let (failures, opened) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
    let prompt = Arc::new(Mutex::new(String::new()));
    let breaks = failures.clone();
    let tool = open_ticket(opened.clone(), move || breaks.store(1, Ordering::SeqCst));
    let app = TestApp::named("model-choice-after-tool")
        .with_agent(chosen_model(failures.clone()))
        .with_model(Arc::new(RecordingModel(prompt.clone())))
        .with_tool(TOOL, tool);
    let runtime = TestRuntime::start(app).await;
    let reason = "The model for this conversation could not be chosen.";
    goes_on_after_the_tool(&runtime, &prompt, &opened, ("model_choice_failed", reason)).await;
    assert_eq!(failures.load(Ordering::SeqCst), 0);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_refused_sandbox_write_after_a_tool_does_not_repeat_the_tool() {
    let opened = Arc::new(AtomicUsize::new(0));
    let prompt = Arc::new(Mutex::new(String::new()));
    let sandbox = Arc::new(OnceLock::<Arc<MemorySandboxBackend>>::new());
    let breaks = sandbox.clone();
    let tool = open_ticket(opened.clone(), move || {
        breaks.get().expect("the sandbox").refuse_writes(1);
    });
    let app = TestApp::named("sandbox-write-after-tool")
        .with_module(guidance())
        .with_model(Arc::new(RecordingModel(prompt.clone())))
        .with_tool(TOOL, tool);
    let runtime = TestRuntime::start(app).await;
    assert!(sandbox.set(runtime.sandbox.clone()).is_ok());
    let reason = "The agent could not write its working files to its sandbox.";
    goes_on_after_the_tool(
        &runtime,
        &prompt,
        &opened,
        ("sandbox_files_not_written", reason),
    )
    .await;
    assert_eq!(runtime.sandbox.refused_writes_left(), 0);
    runtime.shutdown().await;
}
