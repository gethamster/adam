//! 1:1 ports of eve's `cli/commands/registry-setup-command.test.ts` (`runRegistrySetupCommand`).
//!
//! eve fakes the child with an `EventEmitter` (`protocolChild`); [`FakeChild`] is that stub over
//! [`RegistrySetupTransport`]. The cases about the spawned process itself (its environment, its
//! free-form output) spawn a real `sh` child instead.
//!
//! Adapted (no adam equivalent): "rejects a binary the installed package does not declare" and
//! "does not download a missing setup package" resolve a Node package's `bin` from its installed
//! `package.json`; adam runs a declared setup through `cargo run -p <package> --bin <bin>` (or
//! its own binary), which reports a missing package or binary itself.

use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::{Value, json};

use super::*;
use crate::prompter::{PrompterLog, TextOptions};

/// eve's `protocolChild`: `ready`, the scripted messages (a completed result by default), then
/// `close` with `exit`.
struct FakeChild {
    inbound: VecDeque<Value>,
    outbound: Vec<RegistrySetupParentMessage>,
    exit: RegistrySetupExit,
    terminated: bool,
}

impl FakeChild {
    fn protocol(messages: Vec<Value>, code: i32) -> Self {
        let mut inbound = VecDeque::from([json!({"type": "ready", "version": 2})]);
        inbound.extend(messages);
        Self::raw(inbound.into(), code)
    }

    fn completed() -> Self {
        Self::protocol(vec![result(json!({"kind": "completed", "facts": []}))], 0)
    }

    fn raw(inbound: Vec<Value>, code: i32) -> Self {
        Self {
            inbound: inbound.into(),
            outbound: Vec::new(),
            exit: RegistrySetupExit {
                code: Some(code),
                signal: None,
            },
            terminated: false,
        }
    }
}

#[async_trait]
impl RegistrySetupTransport for FakeChild {
    async fn recv(&mut self) -> SetupResult<Option<RegistrySetupChildMessage>> {
        match self.inbound.pop_front() {
            Some(value) => Ok(Some(parse_child_message(&value)?)),
            None => Ok(None),
        }
    }

    async fn send(&mut self, message: &RegistrySetupParentMessage) -> SetupResult<()> {
        self.outbound.push(message.clone());
        Ok(())
    }

    async fn wait_exit(&mut self) -> SetupResult<RegistrySetupExit> {
        Ok(self.exit.clone())
    }

    fn terminate(&mut self) {
        self.terminated = true;
    }
}

fn result(outcome: Value) -> Value {
    json!({"type": "result", "outcome": outcome})
}

/// eve's `createPrompter()`: answers every text prompt with `"answer"`, records the rest.
#[derive(Default)]
struct Recorder {
    replaces_content: bool,
    texts: Mutex<Vec<String>>,
    notes: Mutex<Vec<String>>,
    log: RecordingLog,
}

#[derive(Default)]
struct RecordingLog(Mutex<Vec<String>>);

impl RecordingLog {
    fn push(&self, entry: String) {
        self.0.lock().expect("lock").push(entry);
    }

    fn entries(&self) -> Vec<String> {
        self.0.lock().expect("lock").clone()
    }
}

impl PrompterLog for RecordingLog {
    fn message(&self, text: &str) {
        self.push(format!("message:{text}"));
    }
    fn info(&self, text: &str) {
        self.push(format!("info:{text}"));
    }
    fn success(&self, text: &str) {
        self.push(format!("success:{text}"));
    }
    fn warning(&self, text: &str) {
        self.push(format!("warning:{text}"));
    }
    fn error(&self, text: &str) {
        self.push(format!("error:{text}"));
    }
    fn command_output(&self, text: &str) {
        self.push(format!("commandOutput:{text}"));
    }
}

#[async_trait]
impl Prompter for Recorder {
    async fn text(&self, opts: TextOptions) -> SetupResult<String> {
        self.texts.lock().expect("lock").push(opts.message);
        Ok("answer".to_string())
    }
    async fn password(&self, _opts: PasswordOptions) -> SetupResult<String> {
        Ok("answer".to_string())
    }
    async fn select(&self, _opts: SingleSelectOptions) -> SetupResult<String> {
        Ok("selected".to_string())
    }
    async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
        Ok(vec!["selected".to_string()])
    }
    fn note(&self, message: &str, _title: Option<&str>, _tone: NoteTone) {
        self.notes.lock().expect("lock").push(message.to_string());
    }
    fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
    fn outro(&self, _message: &str) {}
    fn replaces_content(&self) -> bool {
        self.replaces_content
    }
    fn log(&self) -> &dyn PrompterLog {
        &self.log
    }
}

async fn run(child: &mut FakeChild, prompter: &Recorder) -> SetupResult<RegistrySetupOutcome> {
    run_registry_setup_child(child, prompter, &Signal::none()).await
}

/// A real `sh` setup child for registry item `item`, running `script`.
async fn run_sh(script: &str, item: &str, prompter: &Recorder) -> RegistrySetupOutcome {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut child = spawn_registry_setup_child(
        "sh",
        &["-c".to_string(), script.to_string()],
        dir.path(),
        item,
    )
    .expect("spawned");
    run_registry_setup_child(&mut child, prompter, &Signal::none())
        .await
        .expect("outcome")
}

const READY_LINE: &str = r#"printf '{"type":"ready","version":2}\n'"#;

/// "runs a package binary with IPC while the parent owns stdin"
///
/// The child runs in the project directory with eve's `EVE_SETUP`, `EVE_SETUP_ITEM` and
/// `EVE_SETUP_PROTOCOL` environment; its stdout is the protocol wire.
#[tokio::test]
async fn runs_a_package_binary_with_ipc_while_the_parent_owns_stdin() {
    let script = format!(
        r#"{READY_LINE}; printf '{{"type":"result","outcome":{{"kind":"completed","facts":[{{"label":"env","value":"%s %s %s"}}]}}}}\n' "$EVE_SETUP" "$EVE_SETUP_ITEM" "$EVE_SETUP_PROTOCOL""#
    );
    let outcome = run_sh(&script, "channel/slack", &Recorder::default()).await;
    let RegistrySetupOutcome::Completed { completion } = outcome else {
        panic!("expected completion, got {outcome:?}");
    };
    assert_eq!(completion.facts.len(), 1);
    assert_eq!(completion.facts[0].value, "1 channel/slack 2");
    assert_eq!(
        registry_setup_child_env("channel/slack"),
        vec![
            ("EVE_SETUP", "1".to_string()),
            ("EVE_SETUP_ITEM", "channel/slack".to_string()),
            ("EVE_SETUP_PROTOCOL", "2".to_string()),
        ]
    );
}

/// "routes child prompts through the parent prompter"
#[tokio::test]
async fn routes_child_prompts_through_the_parent_prompter() {
    let mut child = FakeChild::protocol(
        vec![
            json!({"type": "prompt", "id": 7, "prompt": {"kind": "text", "message": "Workspace name"}}),
            result(json!({"kind": "completed", "facts": []})),
        ],
        0,
    );
    let prompter = Recorder::default();
    run(&mut child, &prompter).await.expect("outcome");
    assert_eq!(
        prompter.texts.lock().expect("lock").as_slice(),
        &["Workspace name".to_string()]
    );
    assert_eq!(
        child.outbound,
        vec![RegistrySetupParentMessage::PromptResult {
            id: 7,
            value: Some(json!("answer")),
            cancelled: false,
        }]
    );
}

/// "streams child output through a plain parent prompter"
///
/// adam's wire is the child's stdout, so its free-form output is stderr.
#[tokio::test]
async fn streams_child_output_through_a_plain_parent_prompter() {
    let script = format!(
        r#"echo connecting >&2; {READY_LINE}; printf '{{"type":"result","outcome":{{"kind":"completed","facts":[]}}}}\n'"#
    );
    let prompter = Recorder::default();
    run_sh(&script, "channel/slack", &prompter).await;
    assert!(
        prompter
            .log
            .entries()
            .contains(&"commandOutput:connecting".to_string()),
        "{:?}",
        prompter.log.entries()
    );
}

/// "keeps successful child presentation transient for replaceable TUI flows"
#[tokio::test]
async fn keeps_successful_child_presentation_transient_for_replaceable_tui_flows() {
    let mut child = FakeChild::protocol(
        vec![
            json!({"type": "log", "level": "success", "text": "Scaffolded channel"}),
            json!({"type": "note", "title": "Text your agent", "message": "+15551234567", "tone": "success"}),
            result(json!({"kind": "completed", "facts": []})),
        ],
        0,
    );
    let prompter = Recorder {
        replaces_content: true,
        ..Recorder::default()
    };
    run(&mut child, &prompter).await.expect("outcome");
    assert!(prompter.log.entries().is_empty());
    assert!(prompter.notes.lock().expect("lock").is_empty());
}

/// "uses a structured child failure without exposing its stack"
#[tokio::test]
async fn uses_a_structured_child_failure_without_exposing_its_stack() {
    let mut child = FakeChild::protocol(
        vec![result(json!({
            "kind": "failed",
            "error": {"message": "Photon approval was denied.", "details": ["at setupPhoton"]},
        }))],
        1,
    );
    let error = run(&mut child, &Recorder::default())
        .await
        .expect_err("failed");
    assert_eq!(error.to_string(), "Photon approval was denied.");
}

/// "preserves additive deployment metadata on protocol v1"
#[tokio::test]
async fn preserves_additive_deployment_metadata_on_protocol_v1() {
    let mut child = FakeChild::protocol(
        vec![result(json!({
            "kind": "completed",
            "facts": [{"label": "Open Linear", "value": "https://linear.app", "kind": "url"}],
            "deploymentRequired": true,
        }))],
        0,
    );
    let outcome = run(&mut child, &Recorder::default())
        .await
        .expect("outcome");
    assert_eq!(
        serde_json::to_value(&outcome).expect("json"),
        json!({
            "kind": "completed",
            "facts": [{"label": "Open Linear", "value": "https://linear.app", "kind": "url"}],
            "deploymentRequired": true,
        })
    );
}

/// "returns durable setup notes with successful completion"
#[tokio::test]
async fn returns_durable_setup_notes_with_successful_completion() {
    let facts = json!([
        {"label": "Text your agent", "value": "+15550000000", "kind": "phone"},
        {
            "label": "Photon project",
            "value": "https://app.photon.codes/dashboard/project-id",
            "kind": "url",
        },
    ]);
    let mut child = FakeChild::protocol(
        vec![result(json!({"kind": "completed", "facts": facts.clone()}))],
        0,
    );
    let outcome = run(&mut child, &Recorder::default())
        .await
        .expect("outcome");
    assert_eq!(
        serde_json::to_value(&outcome).expect("json"),
        json!({"kind": "completed", "facts": facts})
    );
}

/// "cancels the setup child through IPC and its process group"
#[tokio::test]
async fn cancels_the_setup_child_through_ipc_and_its_process_group() {
    let mut child = FakeChild::raw(vec![result(json!({"kind": "cancelled"}))], 130);
    let (signal, aborter) = Signal::new();
    aborter.abort();
    let outcome = run_registry_setup_child(&mut child, &Recorder::default(), &signal)
        .await
        .expect("outcome");
    assert_eq!(outcome, RegistrySetupOutcome::Cancelled);
    assert_eq!(child.outbound, vec![RegistrySetupParentMessage::Cancel]);
    assert!(!child.terminated);
}

/// "rejects a setup command that does not speak the protocol"
#[tokio::test]
async fn rejects_a_setup_command_that_does_not_speak_the_protocol() {
    let mut child = FakeChild::raw(Vec::new(), 0);
    let error = run(&mut child, &Recorder::default())
        .await
        .expect_err("rejected");
    assert!(
        error
            .to_string()
            .contains("exited with code 0 before reporting a result"),
        "{error}"
    );
}

/// "returns a structured setup blocker from the child"
#[tokio::test]
async fn returns_a_structured_setup_blocker_from_the_child() {
    let mut child = FakeChild::protocol(
        vec![result(json!({
            "kind": "blocked",
            "blocker": {
                "status": "input_required",
                "question": {"key": "mode", "kind": "confirm", "message": "Mode?", "required": true},
            },
        }))],
        0,
    );
    let outcome = run(&mut child, &Recorder::default())
        .await
        .expect("outcome");
    let value = serde_json::to_value(&outcome).expect("json");
    assert_eq!(value["kind"], "blocked");
    assert_eq!(value["blocker"]["status"], "input_required");
    assert_eq!(value["blocker"]["question"]["key"], "mode");
}

/// A completed child that exits non-zero is not a success (eve's close handler).
#[tokio::test]
async fn a_completed_child_that_exits_non_zero_is_an_error() {
    let mut child = FakeChild::completed();
    child.exit.code = Some(3);
    let error = run(&mut child, &Recorder::default())
        .await
        .expect_err("rejected");
    assert_eq!(
        error.to_string(),
        "Setup command reported success, then exited with code 3."
    );
}
