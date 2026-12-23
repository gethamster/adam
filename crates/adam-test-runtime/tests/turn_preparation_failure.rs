//! What an agent does before it calls its model can fail once: choosing the model, or writing
//! the agent's own files to its sandbox. Only that turn fails. The person reads what failed and
//! that they can send the message again, and the next message is answered.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::agent::{AgentDefinition, ModelSelection, StaticModel};
use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::skill::{DynamicSkillResult, SkillDefinition};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_protocol::{DeliverPayload, RunMode, SendCommand, SessionCommand, UserContent};
use adam_test_runtime::{TestApp, TestRuntime, TestSession};
use serde_json::{Value, json};

const NEXT: &str = "Send your message again.";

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

async fn first_message(runtime: &TestRuntime) -> TestSession {
    let message = RunInputMessage {
        message: Some(UserContent::text("Hello.")),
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
    let mut session = first_message(&runtime).await;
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
    let mut session = first_message(&runtime).await;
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
    let mut session = first_message(&runtime).await;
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
