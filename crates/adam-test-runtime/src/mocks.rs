//! Declarative test doubles (`internal/testing/mocks/mock-tool.ts`,
//! `internal/testing/mocks/mock-sandbox.ts`).
//!
//! [`mock_tool`] builds a runtime-owned [`ResolvedToolDefinition`] from a name and an optional
//! body, with deterministic defaults. [`mock_sandbox`] builds an in-memory [`SandboxSession`] that
//! stores files in a map, answers commands from a declarative stub table (or a fallback), and
//! records every interaction for assertions.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use adam_compiler::manifest::CompiledToolDefinition;
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::sandbox::{
    RuntimeSandboxSession, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{ToolDefinition, ToolExecuteFn};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_protocol::JsonObject;
use adam_runtime::types::ResolvedToolDefinition;
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;

// ---------------------------------------------------------------------------------------------
// mockTool
// ---------------------------------------------------------------------------------------------

/// Declarative description of one synthetic authored tool (`MockToolInput`).
#[derive(Clone, Default)]
pub struct MockToolInput {
    /// Tool name exposed to the model.
    pub name: String,
    /// Human-readable description; defaults to `"<name> mock tool."`.
    pub description: Option<String>,
    /// JSON-schema input; `None` matches tools that accept no inputs.
    pub input_schema: Option<JsonObject>,
    /// Tool body. When omitted the tool is registered but not executable.
    pub execute: Option<ToolExecuteFn>,
    /// Logical path override; defaults to `tools/<name>.ts` with unsafe characters scrubbed.
    pub logical_path: Option<String>,
}

/// Builds a runtime-owned tool definition from a compact descriptor (`mockTool`).
pub fn mock_tool(input: MockToolInput) -> ResolvedToolDefinition {
    let logical_path = input
        .logical_path
        .unwrap_or_else(|| format!("tools/{}.ts", sanitize_logical_path_segment(&input.name)));
    let description = input
        .description
        .unwrap_or_else(|| format!("{} mock tool.", input.name));
    let definition = input.execute.map(|execute| {
        Arc::new(ToolDefinition::new(
            description.clone(),
            input.input_schema.clone().unwrap_or_default(),
            execute,
        ))
    });
    let compiled = CompiledToolDefinition {
        available_in_subagents: None,
        behavior: None,
        description: description.clone(),
        execution: None,
        export_name: None,
        has_execute: definition.is_some(),
        has_model_output_projection: false,
        input_schema: input.input_schema,
        logical_path: logical_path.clone(),
        name: input.name.clone(),
        output_schema: None,
        requires_approval: false,
        source_id: logical_path.clone(),
        workflow_program: None,
        web_search_layout: false,
    };
    ResolvedToolDefinition {
        name: input.name,
        description,
        definition,
        compiled: Arc::new(compiled),
        owner: AgentSourceOwner::Application,
        source: ModuleSourceRef::new(logical_path.clone(), logical_path),
    }
}

/// Passes letters, digits, `_` and `-` through and collapses every other run to one `-`.
fn sanitize_logical_path_segment(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut in_run = false;
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch);
            in_run = false;
        } else if !in_run {
            out.push('-');
            in_run = true;
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------
// mockSandbox
// ---------------------------------------------------------------------------------------------

/// Fallback command handler (`MockSandboxInput.run`).
pub type MockRunFn = Arc<
    dyn Fn(SandboxRunOptions) -> BoxFuture<'static, Result<SandboxCommandResult, BoxError>>
        + Send
        + Sync,
>;

/// Callback run when authored code stops or deletes the sandbox.
pub type MockLifecycleFn = Arc<dyn Fn() + Send + Sync>;

/// Declarative description of a mock sandbox (`MockSandboxInput`).
#[derive(Clone, Default)]
pub struct MockSandboxInput {
    /// Stable sandbox identifier; defaults to `"sbx_mock"`.
    pub id: Option<String>,
    /// Initial file contents; relative paths are anchored under `/workspace`.
    pub initial_files: BTreeMap<String, String>,
    /// Pre-registered responses keyed by the exact command string.
    pub commands: HashMap<String, SandboxCommandResult>,
    /// Fallback for commands without a stub; defaults to exit code 0 with empty output.
    pub run: Option<MockRunFn>,
    pub delete: Option<MockLifecycleFn>,
    pub stop: Option<MockLifecycleFn>,
}

/// One write observed by the mock, with its exact bytes (`MockSandboxWrite`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MockSandboxWrite {
    pub path: String,
    pub content: Bytes,
}

#[derive(Default)]
struct MockSandboxState {
    command_log: Vec<String>,
    removed_paths: Vec<String>,
    network_policy_updates: Vec<SandboxNetworkPolicy>,
    files: BTreeMap<String, Bytes>,
    writes: Vec<MockSandboxWrite>,
}

/// The in-memory session a [`MockSandbox`] exposes.
pub struct MockSandboxSession {
    id: String,
    input: MockSandboxInput,
    state: Mutex<MockSandboxState>,
}

/// A materialized mock sandbox (`MockSandbox`): the session plus inspection accessors.
#[derive(Clone)]
pub struct MockSandbox {
    pub session: Arc<MockSandboxSession>,
}

impl MockSandbox {
    /// Ordered log of every command received through `run` / `spawn`.
    pub fn command_log(&self) -> Vec<String> {
        self.session.state.lock().command_log.clone()
    }
    /// Ordered log of every path received through `remove_path`.
    pub fn removed_paths(&self) -> Vec<String> {
        self.session.state.lock().removed_paths.clone()
    }
    /// Ordered log of every network policy applied.
    pub fn network_policy_updates(&self) -> Vec<SandboxNetworkPolicy> {
        self.session.state.lock().network_policy_updates.clone()
    }
    /// Current file contents, UTF-8 decoded, keyed by resolved path.
    pub fn files(&self) -> BTreeMap<String, String> {
        self.session
            .state
            .lock()
            .files
            .iter()
            .map(|(path, bytes)| (path.clone(), String::from_utf8_lossy(bytes).into_owned()))
            .collect()
    }
    /// Current file bytes keyed by resolved path.
    pub fn file_bytes(&self) -> BTreeMap<String, Bytes> {
        self.session.state.lock().files.clone()
    }
    /// Ordered log of every write with its exact bytes.
    pub fn writes(&self) -> Vec<MockSandboxWrite> {
        self.session.state.lock().writes.clone()
    }
}

/// Builds an in-memory [`MockSandbox`] from a declarative descriptor (`mockSandbox`).
pub fn mock_sandbox(input: MockSandboxInput) -> MockSandbox {
    let mut state = MockSandboxState::default();
    for (path, contents) in &input.initial_files {
        state.files.insert(
            resolve_workspace_path(path),
            Bytes::from(contents.clone().into_bytes()),
        );
    }
    MockSandbox {
        session: Arc::new(MockSandboxSession {
            id: input.id.clone().unwrap_or_else(|| "sbx_mock".to_string()),
            input,
            state: Mutex::new(state),
        }),
    }
}

/// Anchors a sandbox-relative path under `/workspace`.
fn resolve_workspace_path(path: &str) -> String {
    if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/workspace/{path}")
    }
}

/// The command string a run request stands for (`options.command` in eve).
fn command_string(options: &SandboxRunOptions) -> String {
    match options.shell_command() {
        Some(command) => command.to_string(),
        None => std::iter::once(options.cmd.as_str())
            .chain(options.args.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" "),
    }
}

impl MockSandboxSession {
    async fn run_command(
        &self,
        options: SandboxRunOptions,
    ) -> Result<SandboxCommandResult, BoxError> {
        let command = command_string(&options);
        self.state.lock().command_log.push(command.clone());
        if let Some(stub) = self.input.commands.get(&command) {
            return Ok(stub.clone());
        }
        match &self.input.run {
            Some(fallback) => fallback(options).await,
            None => Ok(SandboxCommandResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            }),
        }
    }

    fn store(&self, path: &str, content: Bytes) {
        let resolved = resolve_workspace_path(path);
        let mut state = self.state.lock();
        state.writes.push(MockSandboxWrite {
            path: resolved.clone(),
            content: content.clone(),
        });
        state.files.insert(resolved, content);
    }
}

impl SandboxSession for MockSandboxSession {
    fn id(&self) -> &str {
        &self.id
    }

    fn resolve_path(&self, path: &str) -> String {
        resolve_workspace_path(path)
    }

    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(self.run_command(options))
    }

    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async move {
            let result = self.run_command(options).await?;
            Ok(Box::new(MockProcess(result)) as Box<dyn SandboxProcess>)
        })
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let bytes = self
            .state
            .lock()
            .files
            .get(&resolve_workspace_path(path))
            .cloned();
        Box::pin(async move {
            Ok(bytes.map(|bytes| futures::stream::once(async move { Ok(bytes) }).boxed()))
        })
    }

    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        let bytes = self
            .state
            .lock()
            .files
            .get(&resolve_workspace_path(path))
            .cloned();
        Box::pin(async move { Ok(bytes) })
    }

    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        let content = self
            .state
            .lock()
            .files
            .get(&resolve_workspace_path(&options.path))
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned());
        Box::pin(async move {
            let Some(content) = content else {
                return Ok(None);
            };
            if options.start_line.is_none() && options.end_line.is_none() {
                return Ok(Some(content));
            }
            let lines: Vec<&str> = content.split('\n').collect();
            let start = options.start_line.unwrap_or(1).saturating_sub(1) as usize;
            let end = (options.end_line.unwrap_or(lines.len() as u64) as usize).min(lines.len());
            Ok(Some(lines.get(start..end).unwrap_or(&[]).join("\n")))
        })
    }

    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            let chunks: Vec<Bytes> = data
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<_, _>>()?;
            self.store(&path, Bytes::from(chunks.concat()));
            Ok(())
        })
    }

    fn write_binary_file(&self, path: &str, data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        self.store(path, data);
        Box::pin(async { Ok(()) })
    }

    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.store(path, Bytes::from(text.into_bytes()));
        Box::pin(async { Ok(()) })
    }

    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let resolved = resolve_workspace_path(&options.path);
        let mut state = self.state.lock();
        state.removed_paths.push(resolved.clone());
        let removed = if options.recursive {
            let prefix = if resolved.ends_with('/') {
                resolved.clone()
            } else {
                format!("{resolved}/")
            };
            let before = state.files.len();
            state
                .files
                .retain(|path, _| path != &resolved && !path.starts_with(&prefix));
            state.files.len() != before
        } else {
            state.files.remove(&resolved).is_some()
        };
        drop(state);
        Box::pin(async move {
            if !removed && !options.force {
                return Err(format!("ENOENT: no such file or directory, rm '{resolved}'").into());
            }
            Ok(())
        })
    }

    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.state.lock().network_policy_updates.push(policy);
        Box::pin(async { Ok(()) })
    }
}

impl RuntimeSandboxSession for MockSandboxSession {
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        if let Some(delete) = &self.input.delete {
            delete();
        }
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        if let Some(stop) = &self.input.stop {
            stop();
        }
        Box::pin(async { Ok(()) })
    }
}

/// A pre-materialized command result wrapped as a process (`synthesizeMockProcess`).
struct MockProcess(SandboxCommandResult);

impl SandboxProcess for MockProcess {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        let bytes = Bytes::from(self.0.stdout.clone().into_bytes());
        futures::stream::once(async move { Ok(bytes) }).boxed()
    }
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
        let bytes = Bytes::from(self.0.stderr.clone().into_bytes());
        futures::stream::once(async move { Ok(bytes) }).boxed()
    }
    fn write_stdin(&self, _bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
        let exit_code = self.0.exit_code;
        Box::pin(async move { Ok(exit_code) })
    }
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
#[path = "mocks_eve_tests.rs"]
mod eve_tests;
