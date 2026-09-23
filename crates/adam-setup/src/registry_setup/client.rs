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

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

use crate::SetupError;
use crate::SetupResult;
use crate::prompter::{
    AcknowledgeOptions, EditableSelectOptions, MultiSelectOptions, NoteTone, NoticeTone,
    PasswordOptions, PromptOption, Prompter, RailSpinner, SelectCommon, SelectNotice,
    SetupSpinnerIntent, SingleSelectOptions, TextOptions,
};
use crate::registry_setup::protocol::{
    REGISTRY_SETUP_PROTOCOL_VERSION, RegistrySetupChildMessage, RegistrySetupLogLevel,
    RegistrySetupOutcome, RegistrySetupParentMessage, RegistrySetupPrompt,
    RegistrySetupStatusIntent,
};
use crate::step::Signal;

/// How a registry-setup child exited (eve's `close` event's `code` and `signal`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrySetupExit {
    pub code: Option<i32>,
    pub signal: Option<String>,
}

impl RegistrySetupExit {
    /// A clean `exit 0`.
    pub fn success() -> Self {
        Self {
            code: Some(0),
            signal: None,
        }
    }
}

/// One line of the registry-setup wire, sent or received (eve's
/// `SetupProcess`). A trait rather than a concrete subprocess type so tests
/// can drive the protocol without spawning a real process, the way eve's
/// tests drive it against an in-memory `EventEmitter` stub.
#[async_trait]
pub trait RegistrySetupTransport: Send + Sync {
    /// Reads the next child message, or `None` once the child closed its
    /// output. Must be cancel-safe: the driver polls it alongside the parent's
    /// cancellation signal.
    async fn recv(&mut self) -> SetupResult<Option<RegistrySetupChildMessage>>;
    async fn send(&mut self, message: &RegistrySetupParentMessage) -> SetupResult<()>;
    /// Waits for the child to exit once its output closed (eve's `close`).
    async fn wait_exit(&mut self) -> SetupResult<RegistrySetupExit> {
        Ok(RegistrySetupExit::success())
    }
    /// Forcibly stops a child that ignored a cancel request (eve's
    /// `terminateChild(child, "SIGTERM")`).
    fn terminate(&mut self) {}
}

/// A spawned registry-setup child process, speaking the protocol as NDJSON
/// over its stdio.
///
/// eve's child speaks the protocol over Node's IPC channel and both stdout
/// and stderr are free-form output the parent streams as command output. adam's
/// wire is stdout, so the child's stderr is the free-form stream: each of its
/// lines surfaces as a `commandOutput` log message.
pub struct ChildProcessTransport {
    child: Child,
    stdin: ChildStdin,
    stdout: Option<BufReader<ChildStdout>>,
    stderr: Option<BufReader<ChildStderr>>,
    /// Partially read lines, kept across cancelled `recv` calls.
    stdout_line: Vec<u8>,
    stderr_line: Vec<u8>,
}

/// eve's child environment: `EVE_SETUP=1`, the registry item being set up,
/// and the protocol version the parent speaks.
pub fn registry_setup_child_env(item: &str) -> Vec<(&'static str, String)> {
    vec![
        ("EVE_SETUP", "1".to_string()),
        ("EVE_SETUP_ITEM", item.to_string()),
        (
            "EVE_SETUP_PROTOCOL",
            REGISTRY_SETUP_PROTOCOL_VERSION.to_string(),
        ),
    ]
}

/// Spawns `program` with `args` in `cwd` as the registry-setup child for
/// `item` (eve's `spawn(process.execPath, [executable, ...args], ...)`).
pub fn spawn_registry_setup_child(
    program: &str,
    args: &[String],
    cwd: &std::path::Path,
    item: &str,
) -> SetupResult<ChildProcessTransport> {
    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(cwd)
        .envs(registry_setup_child_env(item))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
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
    let stderr = child.stderr.take().map(BufReader::new);
    Ok(ChildProcessTransport {
        child,
        stdin,
        stdout: Some(BufReader::new(stdout)),
        stderr,
        stdout_line: Vec::new(),
        stderr_line: Vec::new(),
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

/// Reads one line into `buffer` (cancel-safe: partial reads stay in it);
/// `None` at end of stream.
async fn read_line_into<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    buffer: &mut Vec<u8>,
) -> std::io::Result<Option<String>> {
    let read = reader.read_until(b'\n', buffer).await?;
    if read == 0 && buffer.is_empty() {
        return Ok(None);
    }
    let line = String::from_utf8_lossy(buffer).into_owned();
    buffer.clear();
    Ok(Some(line))
}

#[async_trait]
impl RegistrySetupTransport for ChildProcessTransport {
    async fn recv(&mut self) -> SetupResult<Option<RegistrySetupChildMessage>> {
        loop {
            enum Line {
                Wire(std::io::Result<Option<String>>),
                Output(std::io::Result<Option<String>>),
            }
            let line = match (self.stdout.as_mut(), self.stderr.as_mut()) {
                (None, None) => return Ok(None),
                (Some(stdout), None) => {
                    Line::Wire(read_line_into(stdout, &mut self.stdout_line).await)
                }
                (None, Some(stderr)) => {
                    Line::Output(read_line_into(stderr, &mut self.stderr_line).await)
                }
                (Some(stdout), Some(stderr)) => tokio::select! {
                    line = read_line_into(stdout, &mut self.stdout_line) => Line::Wire(line),
                    line = read_line_into(stderr, &mut self.stderr_line) => Line::Output(line),
                },
            };
            match line {
                Line::Wire(line) => {
                    let line = line.map_err(|error| {
                        SetupError::io("reading registry setup child output", error)
                    })?;
                    let Some(line) = line else {
                        self.stdout = None;
                        continue;
                    };
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let value: Value = serde_json::from_str(trimmed).map_err(|error| {
                        SetupError::message(format!("malformed registry setup message: {error}"))
                    })?;
                    return Ok(Some(parse_child_message(&value)?));
                }
                Line::Output(line) => {
                    let Ok(Some(line)) = line else {
                        self.stderr = None;
                        continue;
                    };
                    let text = line.trim_end_matches(['\r', '\n']);
                    if text.is_empty() {
                        continue;
                    }
                    return Ok(Some(RegistrySetupChildMessage::Log {
                        level: RegistrySetupLogLevel::CommandOutput,
                        text: text.to_string(),
                    }));
                }
            }
        }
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

    async fn wait_exit(&mut self) -> SetupResult<RegistrySetupExit> {
        let status = self
            .child
            .wait()
            .await
            .map_err(|error| SetupError::io("waiting for registry setup child", error))?;
        #[cfg(unix)]
        let signal = std::os::unix::process::ExitStatusExt::signal(&status).map(signal_name);
        #[cfg(not(unix))]
        let signal = None;
        Ok(RegistrySetupExit {
            code: status.code(),
            signal,
        })
    }

    fn terminate(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[cfg(unix)]
fn signal_name(signal: i32) -> String {
    match signal {
        1 => "SIGHUP".to_string(),
        2 => "SIGINT".to_string(),
        9 => "SIGKILL".to_string(),
        15 => "SIGTERM".to_string(),
        other => format!("signal {other}"),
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

/// How often the driver checks the parent's (polled) cancellation signal while it waits for the
/// child.
const CANCEL_POLL: std::time::Duration = std::time::Duration::from_millis(50);
/// eve's 3-second grace between the `cancel` message and `SIGTERM`, in [`CANCEL_POLL`] ticks.
const CANCEL_GRACE_TICKS: u32 = 60;

/// One step of the driver loop: a child message (or the end of its output), or a cancellation
/// poll.
enum DriverStep {
    Message(SetupResult<Option<RegistrySetupChildMessage>>),
    Tick,
}

/// Renders one presentation message (eve's `handlePresentation`). A prompter that replaces
/// transient content (the TUI) keeps a child's successful logs and notes transient: only
/// warnings, errors and command output persist.
async fn handle_presentation(
    transport: &mut dyn RegistrySetupTransport,
    prompter: &dyn Prompter,
    message: RegistrySetupChildMessage,
    open: &mut std::collections::HashMap<u64, Box<dyn RailSpinner>>,
) -> SetupResult<()> {
    let replaces = prompter.replaces_content();
    match message {
        RegistrySetupChildMessage::Ready { .. } | RegistrySetupChildMessage::Result { .. } => {}
        RegistrySetupChildMessage::Prompt { id, prompt } => {
            let response = match render_prompt(prompter, prompt).await? {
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
        RegistrySetupChildMessage::ClosePrompt { id } => {
            if let Some(spinner) = open.remove(&id) {
                spinner.stop();
            }
        }
        RegistrySetupChildMessage::Log { level, text } => {
            let persistent = matches!(
                level,
                RegistrySetupLogLevel::Warning
                    | RegistrySetupLogLevel::Error
                    | RegistrySetupLogLevel::CommandOutput
            );
            if !replaces || persistent {
                match level {
                    RegistrySetupLogLevel::Message => prompter.log().message(&text),
                    RegistrySetupLogLevel::Info => prompter.log().info(&text),
                    RegistrySetupLogLevel::Success => prompter.log().success(&text),
                    RegistrySetupLogLevel::Warning => prompter.log().warning(&text),
                    RegistrySetupLogLevel::Error => prompter.log().error(&text),
                    RegistrySetupLogLevel::CommandOutput => prompter.log().command_output(&text),
                }
            }
        }
        RegistrySetupChildMessage::Note {
            message,
            title,
            tone,
        } => {
            if !replaces || tone == Some(NoteTone::Warning) {
                prompter.note(&message, title.as_deref(), tone.unwrap_or_default());
            }
        }
        RegistrySetupChildMessage::Intro { text, subtitle } => {
            prompter.intro(&text, subtitle.as_deref());
        }
        RegistrySetupChildMessage::Outro { text } => prompter.outro(&text),
        RegistrySetupChildMessage::Status { id, status, intent } => {
            if let Some(spinner) = open.remove(&id) {
                spinner.stop();
            }
            if let Some(status) = status {
                let intent = match intent {
                    Some(RegistrySetupStatusIntent::ExternalAction { emphasis }) => {
                        SetupSpinnerIntent::ExternalAction { emphasis }
                    }
                    None => SetupSpinnerIntent::Progress,
                };
                open.insert(id, prompter.log().spinner(&status, intent));
            }
        }
    }
    Ok(())
}

/// Drives one registry-setup child over `transport` until it exits and maps how it ended
/// (eve's `runRegistrySetupCommand` process lifecycle): answers every prompt through
/// `prompter`, routes presentation, sends `cancel` once when `signal` aborts (and terminates a
/// child that ignores it for three seconds), then resolves the reported outcome against the
/// exit status. A `failed` outcome is an error carrying only the child's message.
pub async fn run_registry_setup_child(
    transport: &mut dyn RegistrySetupTransport,
    prompter: &dyn Prompter,
    signal: &Signal,
) -> SetupResult<RegistrySetupOutcome> {
    let mut ready = false;
    let mut outcome: Option<RegistrySetupOutcome> = None;
    let mut open: std::collections::HashMap<u64, Box<dyn RailSpinner>> =
        std::collections::HashMap::new();
    let mut cancel_ticks: Option<u32> = None;

    let result = loop {
        if signal.aborted() && cancel_ticks.is_none() {
            cancel_ticks = Some(0);
            transport.send(&RegistrySetupParentMessage::Cancel).await?;
        }
        let step = tokio::select! {
            biased;
            message = transport.recv() => DriverStep::Message(message),
            () = cancel_poll() => DriverStep::Tick,
        };
        let message = match step {
            DriverStep::Tick => {
                if let Some(ticks) = cancel_ticks.as_mut() {
                    *ticks += 1;
                    if *ticks == CANCEL_GRACE_TICKS {
                        transport.terminate();
                    }
                }
                continue;
            }
            DriverStep::Message(message) => message,
        };
        let message = match message {
            Ok(Some(message)) => message,
            Ok(None) => break Ok(()),
            Err(error) => break Err(error),
        };
        match message {
            RegistrySetupChildMessage::Ready { version } => {
                if version != REGISTRY_SETUP_PROTOCOL_VERSION {
                    let _ = transport.send(&RegistrySetupParentMessage::Cancel).await;
                    break Err(SetupError::message(format!(
                        "Setup command does not support registry setup protocol v{REGISTRY_SETUP_PROTOCOL_VERSION}."
                    )));
                }
                ready = true;
            }
            RegistrySetupChildMessage::Result { outcome: reported } => outcome = Some(reported),
            other => {
                if let Err(error) = handle_presentation(transport, prompter, other, &mut open).await
                {
                    transport.terminate();
                    break Err(error);
                }
            }
        }
    };
    for (_, spinner) in open.drain() {
        spinner.stop();
    }
    result?;

    let exit = transport.wait_exit().await?;
    let code_text = exit
        .code
        .map_or_else(|| "unknown".to_string(), |code| code.to_string());
    match outcome {
        Some(RegistrySetupOutcome::Completed { completion }) => {
            if exit.code != Some(0) {
                return Err(SetupError::message(format!(
                    "Setup command reported success, then exited with code {code_text}."
                )));
            }
            Ok(RegistrySetupOutcome::Completed { completion })
        }
        Some(RegistrySetupOutcome::Failed { error }) => Err(SetupError::message(error.message)),
        Some(outcome) => Ok(outcome),
        None if signal.aborted()
            || exit.code == Some(130)
            || exit.signal.as_deref() == Some("SIGINT") =>
        {
            Ok(RegistrySetupOutcome::Cancelled)
        }
        None if exit.code == Some(0) && ready => Err(SetupError::message(
            "Setup command exited without reporting a result.",
        )),
        None => Err(SetupError::message(match exit.signal {
            None => {
                format!("Setup command exited with code {code_text} before reporting a result.")
            }
            Some(signal) => {
                format!("Setup command was terminated by {signal} before reporting a result.")
            }
        })),
    }
}

/// One cancellation poll interval. The parent's [`Signal`] is a polled flag, so the driver
/// checks it on a short tick while it waits on the child.
#[allow(clippy::disallowed_methods)]
async fn cancel_poll() {
    tokio::time::sleep(CANCEL_POLL).await;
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
        assert!(
            error
                .to_string()
                .contains("does not support registry setup protocol v2")
        );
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
        assert_eq!(
            error.to_string(),
            "Setup command exited without reporting a result."
        );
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

/// 1:1 ports of eve's `cli/commands/registry-setup-command.test.ts`.
#[cfg(test)]
mod eve_command_tests;
