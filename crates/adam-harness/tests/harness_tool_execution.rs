//! `execution/harness-tool-execution.integration.test.ts`, ported 1:1 against the seam it
//! exercises directly: an inline [`ToolDefinition`] executed through
//! [`adam_context::tool_context::build_base_tool_context`] inside a scoped session, the same
//! path eve's `AppHarness.executeTool` runs through `mockTool`/`createTestRuntime`. No case
//! touches `mkdtemp`, `installBundledCompiledArtifacts`, or a real sandbox backend.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use adam_context::tool_context::{BuildBaseToolContextInput, build_base_tool_context};
use adam_context::{
    ContextContainer, SANDBOX_KEY, SESSION_KEY, SandboxAccess, Session, scoped, share,
};
use adam_definitions::context::SessionInfo;
use adam_definitions::sandbox::{
    SandboxBackendSessionState, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{
    ToolContext, ToolDefinition, ToolError, ToolExecuteFn, ToolExecution, ToolOutcome,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_protocol::{JsonObject, JsonValue, SessionAuth, SessionParent, SessionTurn};
use bytes::Bytes;
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::json;

fn weather_input_schema() -> JsonObject {
    json!({
        "additionalProperties": false,
        "properties": { "city": { "type": "string" } },
        "required": ["city"],
        "type": "object",
    })
    .as_object()
    .unwrap()
    .clone()
}

fn mock_tool(execute: ToolExecuteFn) -> ToolDefinition {
    ToolDefinition::new("Mock tool", weather_input_schema(), execute)
}

fn session(id: &str, turn: (&str, u64), parent: Option<SessionParent>) -> Session {
    Session {
        auth: SessionAuth::default(),
        parent,
        session_id: id.into(),
        turn: SessionTurn {
            id: turn.0.into(),
            sequence: turn.1,
        },
    }
}

fn session_snapshot(session: &SessionInfo) -> JsonValue {
    let mut value = json!({
        "id": session.id,
        "auth": session.auth,
        "turn": session.turn,
    });
    if let Some(parent) = &session.parent {
        value["parent"] = serde_json::to_value(parent).unwrap();
    }
    value
}

async fn run_as_session<F, Fut, T>(
    session: Session,
    sandbox: Option<Arc<dyn SandboxAccess>>,
    f: F,
) -> T
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = T>,
{
    let mut container = ContextContainer::new();
    container.set_virtual_context(&SESSION_KEY, session);
    if let Some(sandbox) = sandbox {
        container.set_virtual_context(&SANDBOX_KEY, sandbox);
    }
    scoped(share(container), f()).await
}

async fn execute_tool(
    tool_name: &str,
    tool: &ToolDefinition,
    input: JsonValue,
) -> Result<JsonValue, ToolError> {
    let ToolExecution::Inline(execute) = &tool.execution else {
        panic!("expected an inline tool execution");
    };
    let ctx = build_base_tool_context(BuildBaseToolContextInput {
        abort: None,
        tool_call_id: "call_1".into(),
        tool_name: tool_name.into(),
    })
    .map_err(ToolError::other)?;
    match execute(input, Arc::new(ctx) as Arc<dyn ToolContext>).await? {
        ToolOutcome::Value(value) => Ok(value),
        _ => panic!("expected a value outcome"),
    }
}

#[derive(Default)]
struct SandboxFiles(Mutex<HashMap<String, String>>);

impl SandboxFiles {
    fn get(&self, path: &str) -> Option<String> {
        self.0.lock().get(path).cloned()
    }
}

type RunFn = Arc<dyn Fn(&str) -> SandboxCommandResult + Send + Sync>;

struct MockSandbox {
    id: String,
    files: Arc<SandboxFiles>,
    run_fn: Option<RunFn>,
}

fn mock_sandbox(id: &str) -> Arc<MockSandbox> {
    Arc::new(MockSandbox {
        id: id.into(),
        files: Arc::default(),
        run_fn: None,
    })
}

fn mock_sandbox_with_run(
    id: &str,
    run_fn: impl Fn(&str) -> SandboxCommandResult + Send + Sync + 'static,
) -> Arc<MockSandbox> {
    Arc::new(MockSandbox {
        id: id.into(),
        files: Arc::default(),
        run_fn: Some(Arc::new(run_fn)),
    })
}

struct MockSandboxSession {
    id: String,
    files: Arc<SandboxFiles>,
    run_fn: Option<RunFn>,
}

fn anchor(path: &str) -> String {
    if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/workspace/{path}")
    }
}

impl SandboxSession for MockSandboxSession {
    fn id(&self) -> &str {
        &self.id
    }
    fn resolve_path(&self, path: &str) -> String {
        anchor(path)
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        let result = match &self.run_fn {
            Some(run_fn) => run_fn(&options.cmd),
            None => SandboxCommandResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            },
        };
        Box::pin(async move { Ok(result) })
    }
    fn spawn(
        &self,
        _options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn read_file(
        &self,
        _path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_binary_file(&self, _path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        let resolved = anchor(&options.path);
        let files = Arc::clone(&self.files);
        Box::pin(async move { Ok(files.get(&resolved)) })
    }
    fn write_file(
        &self,
        _path: &str,
        _data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_binary_file(&self, _path: &str, _data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        let resolved = anchor(path);
        let files = Arc::clone(&self.files);
        Box::pin(async move {
            files.0.lock().insert(resolved, text);
            Ok(())
        })
    }
    fn remove_path(
        &self,
        _options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MockSkillHandle;
impl SkillHandle for MockSkillHandle {
    fn name(&self) -> &str {
        "mock-skill"
    }
    fn file(&self, _relative_path: &str) -> Box<dyn adam_definitions::skill::SkillFile> {
        unimplemented!("not exercised by this file's ported cases")
    }
}

impl SandboxAccess for MockSandbox {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        let id = self.id.clone();
        Box::pin(async move {
            Ok(SandboxBackendSessionState {
                backend_name: "mock".into(),
                metadata: JsonObject::new(),
                session_key: id,
            })
        })
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        let session = Arc::new(MockSandboxSession {
            id: self.id.clone(),
            files: Arc::clone(&self.files),
            run_fn: self.run_fn.clone(),
        }) as Arc<dyn SandboxSession>;
        Box::pin(async move { Ok(Some(session)) })
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn skill_handle(&self, _identifier: &str) -> Box<dyn SkillHandle> {
        Box::new(MockSkillHandle)
    }
}

#[tokio::test]
async fn executes_authored_tools_through_the_harness_owned_pipeline() {
    let weather_tool = mock_tool(Arc::new(|input, _ctx| {
        Box::pin(async move {
            let city = input
                .get("city")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string();
            Ok(ToolOutcome::Value(
                json!({ "city": city, "temperatureF": 72 }),
            ))
        })
    }));

    let result = run_as_session(session("session_1", ("turn_1", 1), None), None, || async {
        execute_tool("get_weather", &weather_tool, json!({ "city": "Brooklyn" })).await
    })
    .await
    .unwrap();

    assert_eq!(result, json!({ "city": "Brooklyn", "temperatureF": 72 }));
}

#[tokio::test]
async fn propagates_authored_execution_failures_as_exceptions() {
    let weather_tool = mock_tool(Arc::new(|_input, _ctx| {
        Box::pin(async move { Err(ToolError::message("weather upstream unavailable")) })
    }));

    let error = run_as_session(session("session_1", ("turn_1", 1), None), None, || async {
        execute_tool("get_weather", &weather_tool, json!({ "city": "Brooklyn" })).await
    })
    .await
    .unwrap_err();

    assert!(error.to_string().contains("weather upstream unavailable"));
}

#[tokio::test]
async fn exposes_session_metadata_to_authored_tool_execution_across_async_work() {
    let captured: Arc<Mutex<Option<JsonValue>>> = Arc::default();
    let capture_for_execute = Arc::clone(&captured);
    let session_probe = ToolDefinition::new(
        "Session probe",
        JsonObject::new(),
        Arc::new(move |_input, ctx: Arc<dyn ToolContext>| {
            let captured = Arc::clone(&capture_for_execute);
            Box::pin(async move {
                tokio::task::yield_now().await;
                *captured.lock() = Some(session_snapshot(ctx.session()));
                Ok(ToolOutcome::Value(JsonValue::Null))
            })
        }),
    );

    run_as_session(
        session("session_async_session", ("turn_async_session_001", 1), None),
        None,
        || async { execute_tool("session_probe", &session_probe, JsonValue::Null).await },
    )
    .await
    .unwrap();

    assert_eq!(
        captured.lock().take().unwrap(),
        json!({
            "auth": { "current": null, "initiator": null },
            "id": "session_async_session",
            "turn": { "id": "turn_async_session_001", "sequence": 1 },
        })
    );
}

#[tokio::test]
async fn exposes_parent_session_lineage_to_authored_child_tool_execution() {
    let captured: Arc<Mutex<Option<JsonValue>>> = Arc::default();
    let capture_for_execute = Arc::clone(&captured);
    let session_probe = ToolDefinition::new(
        "Session probe",
        JsonObject::new(),
        Arc::new(move |_input, ctx: Arc<dyn ToolContext>| {
            let captured = Arc::clone(&capture_for_execute);
            Box::pin(async move {
                *captured.lock() = Some(session_snapshot(ctx.session()));
                Ok(ToolOutcome::Value(JsonValue::Null))
            })
        }),
    );
    let parent = SessionParent {
        call_id: "call_parent_001".into(),
        root_session_id: "session_parent".into(),
        session_id: "session_parent".into(),
        turn: SessionTurn {
            id: "turn_parent_001".into(),
            sequence: 4,
        },
    };

    run_as_session(
        session("session_child", ("turn_child_001", 1), Some(parent)),
        None,
        || async { execute_tool("session_probe", &session_probe, JsonValue::Null).await },
    )
    .await
    .unwrap();

    assert_eq!(
        captured.lock().take().unwrap(),
        json!({
            "auth": { "current": null, "initiator": null },
            "parent": {
                "callId": "call_parent_001",
                "rootSessionId": "session_parent",
                "sessionId": "session_parent",
                "turn": { "id": "turn_parent_001", "sequence": 4 },
            },
            "id": "session_child",
            "turn": { "id": "turn_child_001", "sequence": 1 },
        })
    );
}

#[tokio::test]
async fn allows_authored_tools_to_lazily_resolve_the_sandbox_through_ctx_get_sandbox() {
    let sandbox = mock_sandbox("sbx_tool");
    let sandbox_tool = ToolDefinition::new(
        "Sandbox probe",
        JsonObject::new(),
        Arc::new(|_input, ctx: Arc<dyn ToolContext>| {
            Box::pin(async move {
                let live = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                live.write_text_file("note.txt", "sandbox-note".into())
                    .await
                    .map_err(ToolError::Other)?;
                let content = live
                    .read_text_file(SandboxReadTextFileOptions {
                        path: "note.txt".into(),
                        encoding: None,
                        start_line: None,
                        end_line: None,
                        abort: None,
                    })
                    .await
                    .map_err(ToolError::Other)?;
                Ok(ToolOutcome::Value(json!({ "content": content })))
            })
        }),
    );

    let result = run_as_session(
        session("session_1", ("turn_1", 1), None),
        Some(sandbox.clone() as Arc<dyn SandboxAccess>),
        || async { execute_tool("sandbox_probe", &sandbox_tool, JsonValue::Null).await },
    )
    .await
    .unwrap();

    assert_eq!(result, json!({ "content": "sandbox-note" }));
    assert_eq!(
        sandbox.files.get("/workspace/note.txt"),
        Some("sandbox-note".to_string())
    );
}

#[tokio::test]
async fn lets_authored_tools_resolve_backend_native_sandbox_paths_through_ctx_get_sandbox() {
    let sandbox = mock_sandbox_with_run("sbx_resolve", |command| {
        if command.contains("/workspace/reports/output.txt") {
            SandboxCommandResult {
                exit_code: 0,
                stdout: "resolved-path\n".into(),
                stderr: String::new(),
            }
        } else {
            SandboxCommandResult {
                exit_code: 1,
                stdout: String::new(),
                stderr: format!("unexpected command: {command}"),
            }
        }
    });
    let resolve_tool = ToolDefinition::new(
        "Sandbox resolve",
        JsonObject::new(),
        Arc::new(|_input, ctx: Arc<dyn ToolContext>| {
            Box::pin(async move {
                let live = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let report_path = live.resolve_path("/workspace/reports/output.txt");
                live.write_text_file("/workspace/reports/output.txt", "resolved-path".into())
                    .await
                    .map_err(ToolError::Other)?;
                let result = live
                    .run(SandboxRunOptions {
                        cmd: format!("cat {report_path:?}"),
                        ..Default::default()
                    })
                    .await
                    .map_err(ToolError::Other)?;
                Ok(ToolOutcome::Value(json!({
                    "reportPath": report_path,
                    "stdout": result.stdout.trim(),
                })))
            })
        }),
    );

    let result = run_as_session(
        session("session_1", ("turn_1", 1), None),
        Some(sandbox.clone() as Arc<dyn SandboxAccess>),
        || async { execute_tool("sandbox_resolve", &resolve_tool, JsonValue::Null).await },
    )
    .await
    .unwrap();

    assert_eq!(
        result,
        json!({ "reportPath": "/workspace/reports/output.txt", "stdout": "resolved-path" })
    );
}
