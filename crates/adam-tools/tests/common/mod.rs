//! A fake sandbox and a scoped context for exercising the framework tools.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::{
    ContextContainer, SANDBOX_KEY, SESSION_KEY, SandboxAccess, Session, SharedContext, share,
};
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{
    RuntimeSandboxSession, SandboxBackendSessionState, SandboxCommandResult, SandboxDeleteOptions,
    SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions,
    SandboxRunOptions, SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::skill::{SkillFile, SkillHandle};
use adam_definitions::tool::ToolContext;
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_protocol::{SessionAuth, SessionTurn};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;

/// An in-memory sandbox whose shell only knows the probe commands and canned outputs.
#[derive(Default)]
pub struct FakeSandbox {
    pub id: String,
    pub files: Mutex<BTreeMap<String, String>>,
    pub commands: Mutex<Vec<String>>,
    /// Command prefix → (exit code, stdout, stderr).
    pub responses: Mutex<Vec<(String, i32, String, String)>>,
    pub home: Option<String>,
    pub ripgrep: bool,
}

impl FakeSandbox {
    pub fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            home: Some("/home/agent".to_string()),
            ..Default::default()
        })
    }
    pub fn with_file(self: Arc<Self>, path: &str, content: &str) -> Arc<Self> {
        self.files
            .lock()
            .insert(path.to_string(), content.to_string());
        self
    }
    pub fn respond(
        self: Arc<Self>,
        prefix: &str,
        exit_code: i32,
        stdout: &str,
        stderr: &str,
    ) -> Arc<Self> {
        self.responses.lock().push((
            prefix.to_string(),
            exit_code,
            stdout.to_string(),
            stderr.to_string(),
        ));
        self
    }
}

impl SandboxSession for FakeSandbox {
    fn id(&self) -> &str {
        &self.id
    }
    fn resolve_path(&self, path: &str) -> String {
        if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/workspace/{path}")
        }
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            let command = options.shell_command().unwrap_or("").to_string();
            self.commands.lock().push(command.clone());
            if command.starts_with("printf '%s\\n' \"$HOME\"") {
                return Ok(match &self.home {
                    Some(home) => SandboxCommandResult {
                        exit_code: 0,
                        stdout: format!("{home}\n"),
                        stderr: String::new(),
                    },
                    None => SandboxCommandResult {
                        exit_code: 1,
                        stdout: String::new(),
                        stderr: String::new(),
                    },
                });
            }
            if command.starts_with("command -v rg") {
                return Ok(SandboxCommandResult {
                    exit_code: if self.ripgrep { 1 } else { 127 },
                    stdout: String::new(),
                    stderr: String::new(),
                });
            }
            for (prefix, exit_code, stdout, stderr) in self.responses.lock().iter() {
                if command.starts_with(prefix.as_str()) {
                    return Ok(SandboxCommandResult {
                        exit_code: *exit_code,
                        stdout: stdout.clone(),
                        stderr: stderr.clone(),
                    });
                }
            }
            Ok(SandboxCommandResult {
                exit_code: 127,
                stdout: String::new(),
                stderr: format!("fake sandbox: unknown command {command}"),
            })
        })
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async move {
            let command = options
                .shell_command()
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    std::iter::once(options.cmd.clone())
                        .chain(options.args.iter().map(|arg| {
                            if (arg.starts_with('-') || arg.chars().all(|c| c.is_ascii_digit()))
                                && !arg.contains([' ', '\'', '\n'])
                            {
                                arg.clone()
                            } else {
                                adam_tools::shell_quote::shell_quote(arg)
                            }
                        }))
                        .collect::<Vec<_>>()
                        .join(" ")
                });
            let result = self.run(SandboxRunOptions::shell(command)).await?;
            Ok(Box::new(FakeProcess(result)) as Box<dyn SandboxProcess>)
        })
    }
    fn read_file(
        &self,
        _path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        let path = path.to_string();
        Box::pin(async move { Ok(self.files.lock().get(&path).map(|c| Bytes::from(c.clone()))) })
    }
    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        Box::pin(async move { Ok(self.files.lock().get(&options.path).cloned()) })
    }
    fn write_file(
        &self,
        _path: &str,
        _data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("write_file unsupported".into()) })
    }
    fn write_binary_file(&self, path: &str, data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            self.files
                .lock()
                .insert(path, String::from_utf8_lossy(&data).into_owned());
            Ok(())
        })
    }
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            self.files.lock().insert(path, text);
            Ok(())
        })
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.files.lock().remove(&options.path);
            Ok(())
        })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

struct FakeSkillHandle(String);
impl SkillHandle for FakeSkillHandle {
    fn name(&self) -> &str {
        &self.0
    }
    fn file(&self, _relative_path: &str) -> Box<dyn SkillFile> {
        struct Missing;
        impl SkillFile for Missing {
            fn bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, BoxError>> {
                Box::pin(async { Err("missing".into()) })
            }
            fn text(&self) -> BoxFuture<'_, Result<String, BoxError>> {
                Box::pin(async { Err("missing".into()) })
            }
        }
        Box::new(Missing)
    }
}

pub struct FakeSandboxAccess(pub Arc<FakeSandbox>);

impl SandboxAccess for FakeSandboxAccess {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async {
            Ok(SandboxBackendSessionState {
                backend_name: "fake".into(),
                metadata: Default::default(),
                session_key: "fake".into(),
            })
        })
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        Box::pin(async { Ok(Some(self.0.clone() as Arc<dyn SandboxSession>)) })
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn skill_handle(&self, identifier: &str) -> Box<dyn SkillHandle> {
        Box::new(FakeSkillHandle(identifier.to_string()))
    }
}

/// A scoped context with a session and the fake sandbox bound.
pub fn scope_with_sandbox(sandbox: Arc<FakeSandbox>) -> SharedContext {
    let mut container = ContextContainer::new();
    container.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth::default(),
            parent: None,
            session_id: "session-1".into(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
        },
    );
    container.set_virtual_context(
        &SANDBOX_KEY,
        Arc::new(FakeSandboxAccess(sandbox)) as Arc<dyn SandboxAccess>,
    );
    share(container)
}

/// A tool context built from the active scope.
pub fn tool_context(name: &str) -> Arc<dyn ToolContext> {
    let base = adam_context::build_base_tool_context(adam_context::BuildBaseToolContextInput {
        abort: Some(CancelToken::new()),
        tool_call_id: "call-1".into(),
        tool_name: name.into(),
    })
    .expect("tool context");
    Arc::new(base)
}

impl RuntimeSandboxSession for FakeSandbox {
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

struct FakeProcess(SandboxCommandResult);
impl SandboxProcess for FakeProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        futures::stream::once(async move { Ok(Bytes::from(self.0.stdout.clone())) }).boxed()
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        futures::stream::once(async move { Ok(Bytes::from(self.0.stderr.clone())) }).boxed()
    }
    fn write_stdin(&self, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        Box::pin(async { Ok(self.0.exit_code) })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}
