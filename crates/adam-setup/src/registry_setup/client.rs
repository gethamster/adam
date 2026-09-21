//! Spawns a registry item's own setup program and drives its side of the
//! registry-setup protocol (eve `setup/registry-setup-client.ts`).
//!
//! eve's file is the *child*'s own library: a registry item's setup script
//! imports `createRegistrySetupClient` to build a `Prompter` wired to Node's
//! built-in `child_process` IPC channel back to its parent. adam's registry
//! items are not necessarily linked against this crate at all — `adam add`
//! can install an item written in any language — so there is nothing for a
//! shared child-side library to do beyond speaking the wire protocol, which
//! any program can do without depending on `adam-setup`. What *does* belong
//! in this crate is the other half eve leaves implicit (Node spawns the
//! child and pipes its IPC messages through automatically): the parent-side
//! driver that spawns the child process, decodes
//! [`crate::registry_setup::protocol::RegistrySetupChildMessage`] as NDJSON
//! off its stdout, renders each prompt through the injected
//! [`crate::prompter::Prompter`], and writes
//! [`crate::registry_setup::protocol::RegistrySetupParentMessage`] back as
//! NDJSON on its stdin. This module is that driver.
//!
//! `RegistrySetupChildMessage` and `RegistrySetupPrompt` do not derive
//! `serde` (they carry prompter option types with closures), so this module
//! owns the wire decoding by hand, matching the JSON shape eve's own
//! `registry-setup-protocol.ts` documents (camelCase field names), so a
//! child process written against eve's protocol description interoperates
//! unchanged.

use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::SetupError;
use crate::SetupResult;
use crate::prompter::{
    AcknowledgeOptions, EditableSelectOptions, MultiSelectOptions, NoteTone, NoticeTone,
    PasswordOptions, PromptOption, Prompter, SelectCommon, SelectNotice, SingleSelectOptions,
    TextOptions,
};
use crate::registry_setup::protocol::{
    REGISTRY_SETUP_PROTOCOL_VERSION, RegistrySetupChildMessage, RegistrySetupLogLevel,
    RegistrySetupOutcome, RegistrySetupParentMessage, RegistrySetupPrompt,
};
use crate::step::Signal;

/// One line of the registry-setup wire, sent or received (eve's
/// `SetupProcess`). A trait rather than a concrete subprocess type so tests
/// can drive the protocol without spawning a real process, the way eve's
/// tests drive it against an in-memory `EventEmitter` stub.
#[async_trait]
pub trait RegistrySetupTransport: Send + Sync {
    /// Reads the next child message, or `None` once the child closed its
    /// output without sending a terminal `result`.
    async fn recv(&mut self) -> SetupResult<Option<RegistrySetupChildMessage>>;
    async fn send(&mut self, message: &RegistrySetupParentMessage) -> SetupResult<()>;
}

/// A spawned registry-setup child process, speaking the protocol as NDJSON
/// over its stdio.
pub struct ChildProcessTransport {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

/// Spawns `program` with `args` in `cwd` as a registry-setup child.
pub fn spawn_registry_setup_child(
    program: &str,
    args: &[String],
    cwd: &std::path::Path,
) -> SetupResult<ChildProcessTransport> {
    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut child = command
        .spawn()
        .map_err(|error| SetupError::io(format!("spawning `{program}`"), error))?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| SetupError::message("registry setup child has no stdin"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| SetupError::message("registry setup child has no stdout"))?;
    Ok(ChildProcessTransport {
        child,
        stdin,
        stdout: BufReader::new(stdout),
    })
}

impl ChildProcessTransport {
    /// Waits for the child to exit, best-effort, after the protocol loop ends.
    pub async fn wait(&mut self) -> SetupResult<()> {
        self.child
            .wait()
            .await
            .map_err(|error| SetupError::io("waiting for registry setup child", error))?;
        Ok(())
    }
}

#[async_trait]
impl RegistrySetupTransport for ChildProcessTransport {
    async fn recv(&mut self) -> SetupResult<Option<RegistrySetupChildMessage>> {
        let mut line = String::new();
        let read = self
            .stdout
            .read_line(&mut line)
            .await
            .map_err(|error| SetupError::io("reading registry setup child output", error))?;
        if read == 0 {
            return Ok(None);
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Box::pin(self.recv()).await;
        }
        let value: Value = serde_json::from_str(trimmed).map_err(|error| {
            SetupError::message(format!("malformed registry setup message: {error}"))
        })?;
        Ok(Some(parse_child_message(&value)?))
    }

    async fn send(&mut self, message: &RegistrySetupParentMessage) -> SetupResult<()> {
        let mut line = serde_json::to_string(message)
            .map_err(|error| SetupError::message(format!("{error}")))?;
        line.push('\n');
        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|error| SetupError::io("writing to registry setup child", error))
    }
}

fn field<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    value.get(name)?.as_str()
}

fn parse_notices(value: &Value) -> Vec<SelectNotice> {
    let Some(array) = value.get("notices").and_then(Value::as_array) else {
        return Vec::new();
    };
    array
        .iter()
        .filter_map(|entry| {
            let tone = match field(entry, "tone")? {
                "success" => NoticeTone::Success,
                "info" => NoticeTone::Info,
                "warning" => NoticeTone::Warning,
                "error" => NoticeTone::Error,
                _ => return None,
            };
            Some(SelectNotice {
                tone,
                text: field(entry, "text")?.to_string(),
            })
        })
        .collect()
}

fn parse_prompt_option(value: &Value) -> Option<PromptOption> {
    let prompt_value = value.get("value")?;
    let wire_value = match prompt_value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => return None,
    };
    Some(PromptOption {
        value: wire_value,
        label: field(value, "label")?.to_string(),
        keywords: value
            .get("keywords")
            .and_then(Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
        hint: field(value, "hint").map(str::to_string),
        disabled: value
            .get("disabled")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        disabled_reason: field(value, "disabledReason").map(str::to_string),
        ..PromptOption::default()
    })
}

fn parse_select_common(options: &Value) -> SelectCommon {
    let parsed_options = options
        .get("options")
        .and_then(Value::as_array)
        .map(|entries| entries.iter().filter_map(parse_prompt_option).collect())
        .unwrap_or_default();
    SelectCommon {
        message: field(options, "message").unwrap_or_default().to_string(),
        description: field(options, "description").map(str::to_string),
        options: parsed_options,
        search: options
            .get("search")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        placeholder: field(options, "placeholder").map(str::to_string),
        required: options
            .get("required")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        notices: parse_notices(options),
        ..SelectCommon::default()
    }
}

/// Parses one wire prompt (eve's `RegistrySetupPrompt` JSON shape).
fn parse_prompt(kind: &str, value: &Value) -> SetupResult<RegistrySetupPrompt> {
    match kind {
        "text" => Ok(RegistrySetupPrompt::Text {
            message: field(value, "message").unwrap_or_default().to_string(),
            placeholder: field(value, "placeholder").map(str::to_string),
            default_value: field(value, "defaultValue").map(str::to_string),
            notices: parse_notices(value),
        }),
        "password" => Ok(RegistrySetupPrompt::Password {
            message: field(value, "message").unwrap_or_default().to_string(),
            notices: parse_notices(value),
        }),
        "select" => {
            let options = value.get("options").cloned().unwrap_or(Value::Null);
            let multiple = options
                .get("multiple")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let common = parse_select_common(&options);
            Ok(RegistrySetupPrompt::Select {
                options: Box::new(SingleSelectOptions {
                    common,
                    initial_value: field(&options, "initialValue").map(str::to_string),
                    search_action: None,
                }),
                multiple,
            })
        }
        "editable-select" => {
            let options = value.get("options").cloned().unwrap_or(Value::Null);
            let common = parse_select_common(&options);
            let editable = options.get("editable").cloned().unwrap_or(Value::Null);
            Ok(RegistrySetupPrompt::EditableSelect {
                options: Box::new(SingleSelectOptions {
                    common,
                    initial_value: field(&options, "initialValue").map(str::to_string),
                    search_action: None,
                }),
                editable_value: field(&editable, "value").unwrap_or_default().to_string(),
                editable_default: field(&editable, "defaultValue")
                    .unwrap_or_default()
                    .to_string(),
            })
        }
        "acknowledge" => {
            let options = value.get("options").cloned().unwrap_or(Value::Null);
            Ok(RegistrySetupPrompt::Acknowledge {
                options: AcknowledgeOptions {
                    message: field(&options, "message").unwrap_or_default().to_string(),
                    lines: options
                        .get("lines")
                        .and_then(Value::as_array)
                        .map(|entries| {
                            entries
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default(),
                },
            })
        }
        "choice" => {
            let options = value.get("options").cloned().unwrap_or(Value::Null);
            let actions = options
                .get("actions")
                .and_then(Value::as_array)
                .map(|entries| entries.iter().filter_map(parse_prompt_option).collect())
                .unwrap_or_default();
            Ok(RegistrySetupPrompt::Choice {
                status: field(&options, "status").unwrap_or_default().to_string(),
                context: field(&options, "context").unwrap_or_default().to_string(),
                actions,
            })
        }
        other => Err(SetupError::message(format!(
            "unknown registry setup prompt kind: {other}"
        ))),
    }
}

fn parse_log_level(text: &str) -> SetupResult<RegistrySetupLogLevel> {
    Ok(match text {
        "message" => RegistrySetupLogLevel::Message,
        "info" => RegistrySetupLogLevel::Info,
        "success" => RegistrySetupLogLevel::Success,
        "warning" => RegistrySetupLogLevel::Warning,
        "error" => RegistrySetupLogLevel::Error,
        "commandOutput" => RegistrySetupLogLevel::CommandOutput,
        other => {
            return Err(SetupError::message(format!(
                "unknown registry setup log level: {other}"
            )));
        }
    })
}

/// Parses one wire message the child sent (eve's `RegistrySetupChildMessage`
/// JSON shape, `isRegistrySetupChildMessage`'s discriminant).
pub fn parse_child_message(value: &Value) -> SetupResult<RegistrySetupChildMessage> {
    let kind = field(value, "type")
        .ok_or_else(|| SetupError::message("registry setup message missing \"type\""))?;
    match kind {
        "ready" => {
            let version = value
                .get("version")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    SetupError::message("registry setup ready message missing version")
                })? as u32;
            Ok(RegistrySetupChildMessage::Ready { version })
        }
        "prompt" => {
            let id = value
                .get("id")
                .and_then(Value::as_u64)
                .ok_or_else(|| SetupError::message("registry setup prompt missing id"))?;
            let prompt_kind = value
                .get("prompt")
                .and_then(|prompt| field(prompt, "kind"))
                .ok_or_else(|| SetupError::message("registry setup prompt missing kind"))?
                .to_string();
            let prompt_value = value.get("prompt").cloned().unwrap_or(Value::Null);
            Ok(RegistrySetupChildMessage::Prompt {
                id,
                prompt: parse_prompt(&prompt_kind, &prompt_value)?,
            })
        }
        "close-prompt" => {
            let id = value
                .get("id")
                .and_then(Value::as_u64)
                .ok_or_else(|| SetupError::message("registry setup close-prompt missing id"))?;
            Ok(RegistrySetupChildMessage::ClosePrompt { id })
        }
        "log" => Ok(RegistrySetupChildMessage::Log {
            level: parse_log_level(field(value, "level").unwrap_or_default())?,
            text: field(value, "text").unwrap_or_default().to_string(),
        }),
        "note" => Ok(RegistrySetupChildMessage::Note {
            message: field(value, "message").unwrap_or_default().to_string(),
            title: field(value, "title").map(str::to_string),
            tone: match field(value, "tone") {
                Some("warning") => Some(NoteTone::Warning),
                Some("success") => Some(NoteTone::Success),
                _ => None,
            },
        }),
        "intro" => Ok(RegistrySetupChildMessage::Intro {
            text: field(value, "text").unwrap_or_default().to_string(),
            subtitle: field(value, "subtitle").map(str::to_string),
        }),
        "outro" => Ok(RegistrySetupChildMessage::Outro {
            text: field(value, "text").unwrap_or_default().to_string(),
        }),
        "result" => {
            let outcome: RegistrySetupOutcome =
                serde_json::from_value(value.get("outcome").cloned().unwrap_or(Value::Null))
                    .map_err(|error| {
                        SetupError::message(format!("malformed registry setup outcome: {error}"))
                    })?;
            Ok(RegistrySetupChildMessage::Result { outcome })
        }
        "status" => {
            let id = value
                .get("id")
                .and_then(Value::as_u64)
                .ok_or_else(|| SetupError::message("registry setup status missing id"))?;
            Ok(RegistrySetupChildMessage::Status {
                id,
                status: field(value, "status").map(str::to_string),
                intent: None,
            })
        }
        other => Err(SetupError::message(format!(
            "unknown registry setup message type: {other}"
        ))),
    }
}

/// Renders one prompt through `prompter` and returns the wire value to send
/// back, or `None` when the user cancelled.
async fn render_prompt(
    prompter: &dyn Prompter,
    prompt: RegistrySetupPrompt,
) -> SetupResult<Option<Value>> {
    match prompt {
        RegistrySetupPrompt::Text {
            message,
            placeholder,
            default_value,
            notices,
        } => {
            let result = prompter
                .text(TextOptions {
                    message,
                    placeholder,
                    default_value,
                    notices,
                    ..TextOptions::default()
                })
                .await;
            cancellable(result).map(|value| value.map(Value::String))
        }
        RegistrySetupPrompt::Password {
            message,
            notices: _,
        } => {
            let result = prompter
                .password(PasswordOptions {
                    message,
                    ..PasswordOptions::default()
                })
                .await;
            cancellable(result).map(|value| value.map(Value::String))
        }
        RegistrySetupPrompt::Select { options, multiple } => {
            if multiple {
                let result = prompter
                    .select_many(MultiSelectOptions {
                        common: options.common,
                        initial_values: Vec::new(),
                    })
                    .await;
                cancellable(result).map(|value| {
                    value
                        .map(|values| Value::Array(values.into_iter().map(Value::String).collect()))
                })
            } else {
                let result = prompter.select(*options).await;
                cancellable(result).map(|value| value.map(Value::String))
            }
        }
        RegistrySetupPrompt::EditableSelect {
            options,
            editable_value,
            editable_default,
        } => {
            let result = prompter
                .select_editable(EditableSelectOptions {
                    single: *options,
                    editable_value,
                    editable_default,
                    format_hint: std::sync::Arc::new(|value: &str| value.to_string()),
                    validate: None,
                })
                .await;
            cancellable(result).map(|value| {
                value.and_then(|result| {
                    result.map(|result| match result {
                        crate::prompter::EditableSelectResult::Selected { value } => {
                            json!({ "kind": "selected", "value": value })
                        }
                        crate::prompter::EditableSelectResult::Edited { value, text } => {
                            json!({ "kind": "edited", "value": value, "text": text })
                        }
                    })
                })
            })
        }
        RegistrySetupPrompt::Acknowledge { options } => {
            let result = prompter.acknowledge(options).await;
            cancellable(result).map(|value| value.map(|()| Value::Null))
        }
        RegistrySetupPrompt::Choice {
            status,
            context,
            actions,
        } => {
            prompter.note(&context, Some(&status), NoteTone::Warning);
            let result = prompter
                .select(SingleSelectOptions {
                    common: SelectCommon {
                        message: status,
                        options: actions,
                        ..SelectCommon::default()
                    },
                    ..SingleSelectOptions::default()
                })
                .await;
            cancellable(result).map(|value| value.map(Value::String))
        }
    }
}

fn cancellable<T>(result: SetupResult<T>) -> SetupResult<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(SetupError::Cancelled) => Ok(None),
        Err(error) => Err(error),
    }
}

static NEXT_STATUS_ID: AtomicU64 = AtomicU64::new(1);

/// Drives one registry-setup child over `transport` to completion: answers
/// every prompt through `prompter`, routes logs/notes/intro/outro, and
/// returns the outcome the child reported (eve's implicit parent side —
/// Node wires the IPC channel automatically, so this loop is what stands in
/// for that wiring in adam).
pub async fn run_registry_setup_child(
    transport: &mut dyn RegistrySetupTransport,
    prompter: &dyn Prompter,
    signal: &Signal,
) -> SetupResult<RegistrySetupOutcome> {
    match transport.recv().await? {
        Some(RegistrySetupChildMessage::Ready { version }) => {
            if version != REGISTRY_SETUP_PROTOCOL_VERSION {
                return Err(SetupError::message(format!(
                    "registry setup child speaks protocol version {version}, expected {REGISTRY_SETUP_PROTOCOL_VERSION}"
                )));
            }
        }
        Some(_) => {
            return Err(SetupError::message(
                "registry setup child did not send \"ready\" first",
            ));
        }
        None => {
            return Err(SetupError::message(
                "registry setup child exited before sending \"ready\"",
            ));
        }
    }

    loop {
        if signal.aborted() {
            transport.send(&RegistrySetupParentMessage::Cancel).await?;
        }
        let Some(message) = transport.recv().await? else {
            return Err(SetupError::message(
                "registry setup child exited without reporting an outcome",
            ));
        };
        match message {
            RegistrySetupChildMessage::Ready { .. } => {}
            RegistrySetupChildMessage::Prompt { id, prompt } => {
                let answer = render_prompt(prompter, prompt).await?;
                let response = match answer {
                    Some(value) => RegistrySetupParentMessage::PromptResult {
                        id,
                        value: Some(value),
                        cancelled: false,
                    },
                    None => RegistrySetupParentMessage::PromptResult {
                        id,
                        value: None,
                        cancelled: true,
                    },
                };
                transport.send(&response).await?;
            }
            RegistrySetupChildMessage::ClosePrompt { .. } => {}
            RegistrySetupChildMessage::Log { level, text } => match level {
                RegistrySetupLogLevel::Message => prompter.log().message(&text),
                RegistrySetupLogLevel::Info => prompter.log().info(&text),
                RegistrySetupLogLevel::Success => prompter.log().success(&text),
                RegistrySetupLogLevel::Warning => prompter.log().warning(&text),
                RegistrySetupLogLevel::Error => prompter.log().error(&text),
                RegistrySetupLogLevel::CommandOutput => prompter.log().command_output(&text),
            },
            RegistrySetupChildMessage::Note {
                message,
                title,
                tone,
            } => prompter.note(&message, title.as_deref(), tone.unwrap_or_default()),
            RegistrySetupChildMessage::Intro { text, subtitle } => {
                prompter.intro(&text, subtitle.as_deref());
            }
            RegistrySetupChildMessage::Outro { text } => prompter.outro(&text),
            RegistrySetupChildMessage::Status { status, .. } => {
                let _ = NEXT_STATUS_ID.fetch_add(1, Ordering::Relaxed);
                if let Some(status) = status {
                    prompter.log().message(&status);
                }
            }
            RegistrySetupChildMessage::Result { outcome } => return Ok(outcome),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::{NoteTone as PromptNoteTone, PrompterLog, TextOptions};
    use async_trait::async_trait;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    /// An in-memory transport, the way eve's `SetupProcessStub` fakes IPC
    /// without a real child process.
    #[derive(Default)]
    struct FakeTransport {
        inbound: VecDeque<Value>,
        outbound: Vec<RegistrySetupParentMessage>,
    }

    #[async_trait]
    impl RegistrySetupTransport for FakeTransport {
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
    }

    struct StubPrompter {
        text_answer: Mutex<Option<String>>,
        log: StubLog,
        notes: Mutex<Vec<(String, Option<String>, PromptNoteTone)>>,
    }

    #[derive(Default)]
    struct StubLog(Mutex<Vec<String>>);
    impl PrompterLog for StubLog {
        fn message(&self, text: &str) {
            self.0.lock().unwrap().push(format!("message:{text}"));
        }
        fn info(&self, text: &str) {
            self.0.lock().unwrap().push(format!("info:{text}"));
        }
        fn success(&self, text: &str) {
            self.0.lock().unwrap().push(format!("success:{text}"));
        }
        fn warning(&self, text: &str) {
            self.0.lock().unwrap().push(format!("warning:{text}"));
        }
        fn error(&self, text: &str) {
            self.0.lock().unwrap().push(format!("error:{text}"));
        }
        fn command_output(&self, text: &str) {
            self.0
                .lock()
                .unwrap()
                .push(format!("command_output:{text}"));
        }
    }

    #[async_trait]
    impl Prompter for StubPrompter {
        async fn text(&self, _opts: TextOptions) -> SetupResult<String> {
            match self.text_answer.lock().unwrap().clone() {
                Some(value) => Ok(value),
                None => Err(SetupError::Cancelled),
            }
        }
        async fn password(&self, _opts: crate::prompter::PasswordOptions) -> SetupResult<String> {
            Ok(String::new())
        }
        async fn select(&self, _opts: SingleSelectOptions) -> SetupResult<String> {
            Ok("picked".to_string())
        }
        async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            Ok(vec!["a".to_string(), "b".to_string()])
        }
        fn note(&self, message: &str, title: Option<&str>, tone: PromptNoteTone) {
            self.notes
                .lock()
                .unwrap()
                .push((message.to_string(), title.map(str::to_string), tone));
        }
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}
        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    fn ready() -> Value {
        json!({"type": "ready", "version": REGISTRY_SETUP_PROTOCOL_VERSION})
    }

    #[tokio::test]
    async fn answers_a_text_prompt_and_forwards_the_value() {
        let mut transport = FakeTransport {
            inbound: VecDeque::from([
                ready(),
                json!({"type": "prompt", "id": 1, "prompt": {"kind": "text", "message": "Name?"}}),
                json!({"type": "result", "outcome": {"kind": "completed", "facts": []}}),
            ]),
            outbound: Vec::new(),
        };
        let prompter = StubPrompter {
            text_answer: Mutex::new(Some("Acme".to_string())),
            log: StubLog::default(),
            notes: Mutex::new(Vec::new()),
        };
        let outcome = run_registry_setup_child(&mut transport, &prompter, &Signal::none())
            .await
            .expect("outcome");
        assert_eq!(
            outcome,
            RegistrySetupOutcome::Completed {
                completion: crate::registry_setup::protocol::RegistrySetupCompletion::default()
            }
        );
        assert_eq!(
            transport.outbound,
            vec![RegistrySetupParentMessage::PromptResult {
                id: 1,
                value: Some(Value::String("Acme".to_string())),
                cancelled: false,
            }]
        );
    }

    #[tokio::test]
    async fn reports_a_cancelled_prompt_back_to_the_child() {
        let mut transport = FakeTransport {
            inbound: VecDeque::from([
                ready(),
                json!({"type": "prompt", "id": 1, "prompt": {"kind": "text", "message": "Name?"}}),
                json!({"type": "result", "outcome": {"kind": "cancelled"}}),
            ]),
            outbound: Vec::new(),
        };
        let prompter = StubPrompter {
            text_answer: Mutex::new(None),
            log: StubLog::default(),
            notes: Mutex::new(Vec::new()),
        };
        let outcome = run_registry_setup_child(&mut transport, &prompter, &Signal::none())
            .await
            .expect("outcome");
        assert_eq!(outcome, RegistrySetupOutcome::Cancelled);
        assert_eq!(
            transport.outbound,
            vec![RegistrySetupParentMessage::PromptResult {
                id: 1,
                value: None,
                cancelled: true,
            }]
        );
    }

    #[tokio::test]
    async fn routes_log_note_intro_and_outro_to_the_prompter() {
        let mut transport = FakeTransport {
            inbound: VecDeque::from([
                ready(),
                json!({"type": "log", "level": "warning", "text": "careful"}),
                json!({"type": "note", "message": "fyi", "tone": "success"}),
                json!({"type": "intro", "text": "Setting up"}),
                json!({"type": "outro", "text": "Done"}),
                json!({"type": "result", "outcome": {"kind": "completed", "facts": []}}),
            ]),
            outbound: Vec::new(),
        };
        let prompter = StubPrompter {
            text_answer: Mutex::new(None),
            log: StubLog::default(),
            notes: Mutex::new(Vec::new()),
        };
        run_registry_setup_child(&mut transport, &prompter, &Signal::none())
            .await
            .expect("outcome");
        assert_eq!(
            *prompter.log.0.lock().unwrap(),
            vec!["warning:careful".to_string()]
        );
        assert_eq!(
            *prompter.notes.lock().unwrap(),
            vec![("fyi".to_string(), None, PromptNoteTone::Success)]
        );
    }

    #[tokio::test]
    async fn refuses_a_mismatched_protocol_version() {
        let mut transport = FakeTransport {
            inbound: VecDeque::from([json!({"type": "ready", "version": 999})]),
            outbound: Vec::new(),
        };
        let prompter = StubPrompter {
            text_answer: Mutex::new(None),
            log: StubLog::default(),
            notes: Mutex::new(Vec::new()),
        };
        let error = run_registry_setup_child(&mut transport, &prompter, &Signal::none())
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("protocol version"));
    }

    #[tokio::test]
    async fn reports_a_blocked_outcome() {
        let mut transport = FakeTransport {
            inbound: VecDeque::from([
                ready(),
                json!({
                    "type": "result",
                    "outcome": {
                        "kind": "blocked",
                        "blocker": {
                            "status": "prerequisite_required",
                            "prerequisite": {
                                "kind": "command",
                                "code": "missing-cli",
                                "message": "Install the CLI",
                                "command": "brew install cli"
                            }
                        }
                    }
                }),
            ]),
            outbound: Vec::new(),
        };
        let prompter = StubPrompter {
            text_answer: Mutex::new(None),
            log: StubLog::default(),
            notes: Mutex::new(Vec::new()),
        };
        let outcome = run_registry_setup_child(&mut transport, &prompter, &Signal::none())
            .await
            .expect("outcome");
        assert!(matches!(outcome, RegistrySetupOutcome::Blocked { .. }));
    }

    #[tokio::test]
    async fn fails_when_the_child_exits_without_a_result() {
        let mut transport = FakeTransport {
            inbound: VecDeque::from([ready()]),
            outbound: Vec::new(),
        };
        let prompter = StubPrompter {
            text_answer: Mutex::new(None),
            log: StubLog::default(),
            notes: Mutex::new(Vec::new()),
        };
        let error = run_registry_setup_child(&mut transport, &prompter, &Signal::none())
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("without reporting an outcome"));
    }

    #[tokio::test]
    async fn parses_a_select_prompt_with_options() {
        let value = json!({
            "type": "prompt",
            "id": 2,
            "prompt": {
                "kind": "select",
                "options": {
                    "message": "Pick one",
                    "options": [
                        {"value": "a", "label": "A"},
                        {"value": "b", "label": "B", "hint": "recommended"}
                    ]
                }
            }
        });
        let message = parse_child_message(&value).expect("parsed");
        match message {
            RegistrySetupChildMessage::Prompt {
                id,
                prompt: RegistrySetupPrompt::Select { options, multiple },
            } => {
                assert_eq!(id, 2);
                assert!(!multiple);
                assert_eq!(options.common.options.len(), 2);
                assert_eq!(
                    options.common.options[1].hint.as_deref(),
                    Some("recommended")
                );
            }
            other => panic!("unexpected message: {other:?}"),
        }
    }
}
