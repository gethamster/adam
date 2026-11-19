//! Actual background-task production through the existing stateless tools/call SSE transport.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, ToolDefinition, ToolError, ToolExecution,
    ToolExecutionShape, ToolLifetime, ToolOutcome, ToolSuspend, WorkflowToolExecuteFn,
};
use adam_workflow::store::ListRunsParams;
use tokio::sync::Semaphore;

use super::*;

pub(super) const TOOL: &str = "nested_background";
const WORKFLOW: &str = "workflow//mcp-invocation-lifecycle//nested-background//execute";
const COMPLETE: &str = "mcp-nested-complete";
const CANCEL: &str = "mcp-nested-cancel";
const INTERIM: &str = "MCP-NESTED-INTERIM";
const FINAL: &str = "MCP-NESTED-FINAL";
const RESULT: &str = "MCP-NESTED-TASK-RESULT";

struct GatedTask {
    release: Semaphore,
    entered: AtomicUsize,
    completed: AtomicUsize,
    interim: AtomicUsize,
    final_response: AtomicUsize,
    requests: AtomicUsize,
    receipt: Mutex<Option<String>>,
}

impl GatedTask {
    fn new() -> Self {
        Self {
            release: Semaphore::new(0),
            entered: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            interim: AtomicUsize::new(0),
            final_response: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            receipt: Mutex::new(None),
        }
    }
}

pub(super) struct NestedWork {
    cases: BTreeMap<String, Arc<GatedTask>>,
}

impl NestedWork {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            cases: [COMPLETE, CANCEL]
                .into_iter()
                .map(|case| (case.into(), Arc::new(GatedTask::new())))
                .collect(),
        })
    }
}

fn schema() -> adam_protocol::JsonObject {
    json!({"type":"object","additionalProperties":false,"required":["case"],
        "properties":{"case":{"type":"string","enum":[COMPLETE,CANCEL]}}})
    .as_object()
    .unwrap()
    .clone()
}

fn behavior() -> CompiledToolBehavior {
    CompiledToolBehavior {
        handling: Some(CompiledToolHandling::WorkflowTool {
            workflow_id: WORKFLOW.into(),
        }),
        shape: Some(ToolExecutionShape {
            lifetime: ToolLifetime::Task,
            suspend: ToolSuspend::Workflow,
        }),
        ..Default::default()
    }
}

pub(super) fn compiled_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        available_in_subagents: None,
        behavior: Some(behavior()),
        description: "Runs one gated background task owned by the invocation.".into(),
        execution: Some(Default::default()),
        export_name: None,
        has_execute: true,
        has_model_output_projection: false,
        input_schema: Some(schema()),
        logical_path: "tools/nested_background.rs".into(),
        name: TOOL.into(),
        output_schema: None,
        requires_approval: false,
        source_id: TOOL.into(),
        workflow_program: None,
        web_search_layout: false,
    }
}

pub(super) fn definition(work: Arc<NestedWork>) -> ToolDefinition {
    let execute: WorkflowToolExecuteFn = Arc::new(move |input, ctx| {
        let work = work.clone();
        Box::pin(async move {
            let case = input["case"]
                .as_str()
                .ok_or_else(|| ToolError::message("Missing fixture case."))?
                .to_owned();
            let gate = work
                .cases
                .get(&case)
                .cloned()
                .ok_or_else(|| ToolError::message("Unknown fixture case."))?;
            let abort = ctx.abort().clone();
            let output = ctx.step("gatedNestedWork", json!({"case":case}), Arc::new(move |input| {
                let gate = gate.clone();
                let abort = abort.clone();
                Box::pin(async move {
                    gate.entered.fetch_add(1, Ordering::SeqCst);
                    tokio::select! {
                        permit = gate.release.acquire() => {
                            permit.map_err(|_| ToolError::message("Fixture gate closed."))?.forget();
                            gate.completed.fetch_add(1, Ordering::SeqCst);
                            Ok(json!(format!("{RESULT}:{}", input["case"].as_str().unwrap())))
                        }
                        _ = abort.cancelled() => Err(ToolError::Cancelled),
                    }
                })
            })).await?;
            Ok(ToolOutcome::Value(output))
        })
    });
    // This is the same registered native body that the actual authored definition dispatches.
    // The fixture never seeds a task registry or writes a task-result delivery itself.
    adam_session::register_workflow(WORKFLOW, execute.clone());
    let mut tool = ToolDefinition::new(
        "Runs gated owned work.",
        schema(),
        Arc::new(|_, _| {
            Box::pin(async { Err(ToolError::message("Background work cannot execute inline.")) })
        }),
    );
    tool.execution = ToolExecution::Background {
        workflow_id: WORKFLOW.into(),
        execute,
    };
    tool.behavior = Some(behavior());
    tool
}

fn model(work: Arc<NestedWork>) -> MockModel {
    MockModel::respond(move |request| {
        let case = request
            .user_messages
            .iter()
            .find(|message| work.cases.contains_key(message.as_str()))
            .expect("the actual invocation message identifies the fixture case");
        let gate = &work.cases[case];
        let receipt = request
            .tool_results
            .iter()
            .find(|result| result.name == TOOL);
        if receipt.is_none() {
            gate.requests.fetch_add(1, Ordering::SeqCst);
            return MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(TOOL, json!({"case":case}))],
                ..Default::default()
            };
        }
        let receipt = receipt.unwrap();
        assert!(
            !receipt.is_error,
            "actual background admission failed: {receipt:?}"
        );
        assert_eq!(receipt.output["status"], "working");
        *gate.receipt.lock().unwrap() = Some(
            receipt.output["taskId"]
                .as_str()
                .expect("real working receipt")
                .into(),
        );
        let marker = format!("{RESULT}:{case}");
        if let Some(delivered) = request
            .messages
            .iter()
            .find(|message| message.role == "user" && message.text.contains(&marker))
        {
            assert_eq!(
                gate.completed.load(Ordering::SeqCst),
                1,
                "final output requires the actual gated producer result"
            );
            gate.final_response.fetch_add(1, Ordering::SeqCst);
            let actual = delivered
                .text
                .lines()
                .find(|line| line.starts_with(&marker))
                .expect("the real task notification carries the producer output");
            MockModelResponse::from(format!("{FINAL}:{actual}"))
        } else {
            gate.interim.fetch_add(1, Ordering::SeqCst);
            MockModelResponse::from(INTERIM)
        }
    })
}

async fn stream_events(engine: &Engine, invocation: &str) -> Vec<JsonValue> {
    let chunks = engine
        .store()
        .stream_chunks(invocation, "default", 0, 10_000)
        .await
        .unwrap()
        .chunks;
    let bytes: Vec<_> = chunks
        .iter()
        .flat_map(|chunk| chunk.iter().copied())
        .collect();
    String::from_utf8(bytes)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("native NDJSON event"))
        .collect()
}

async fn await_interim_and_actual_task(
    engine: &Engine,
    invocation: &str,
    case: &str,
    gate: &GatedTask,
) -> String {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let events = stream_events(engine, invocation).await;
            let interim = events.iter().any(|event| {
                event["type"] == "message.completed"
                    && event["data"]["message"]
                        .as_str()
                        .is_some_and(|message| message.contains(INTERIM))
            });
            if gate.entered.load(Ordering::SeqCst) == 1 && interim {
                let task_id = gate
                    .receipt
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("model observed the actual receipt");
                let runs = engine
                    .store()
                    .list_runs(ListRunsParams {
                        limit: 1000,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let run = runs
                    .data
                    .iter()
                    .find(|run| run.input["toolName"] == TOOL && run.input["input"]["case"] == case)
                    .expect("actual task run dispatched by the producer");
                assert_ne!(run.run_id, invocation);
                let owner = engine.store().get_run(invocation).await.unwrap();
                assert_eq!(owner.input["serializedContext"]["eve.mode"], "task");
                assert_eq!(run.input["execution"], "background");
                assert_eq!(run.input["taskId"], task_id);
                assert!(
                    !run.status.is_terminal(),
                    "owned task must still be live behind its gate"
                );
                assert_eq!(gate.requests.load(Ordering::SeqCst), 1);
                assert_eq!(gate.completed.load(Ordering::SeqCst), 0);
                assert_eq!(gate.final_response.load(Ordering::SeqCst), 0);
                assert!(
                    !events
                        .iter()
                        .any(|event| event["type"] == "session.completed")
                );
                return run.run_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("real nested work and committed interim text must become observable")
}

async fn start(router: &axum::Router, message: &str) -> String {
    let started = call_tool(router, "alice", "agent_start", json!({"message":message})).await;
    assert_ne!(started["isError"], true, "{started}");
    assert_eq!(started["structuredContent"]["status"], "working");
    assert!(started["structuredContent"].get("result").is_none());
    started["structuredContent"]["invocationId"]
        .as_str()
        .unwrap()
        .into()
}

async fn assert_held(router: &axum::Router, engine: &Engine, invocation: &str) {
    for _ in 0..3 {
        let view = call_tool(
            router,
            "alice",
            "agent_get",
            json!({"invocationId":invocation}),
        )
        .await;
        assert_eq!(
            view["structuredContent"]["status"], "working",
            "interim text must not terminate the MCP Task: {view}"
        );
        assert!(view["structuredContent"].get("result").is_none());
        assert!(
            !engine
                .store()
                .get_run_metadata(invocation)
                .await
                .unwrap()
                .status
                .is_terminal()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mcp_task_waits_for_its_actual_background_producer_before_publishing_final_output() {
    let _guard = MCP_FIXTURE_LOCK.lock().await;
    let work = NestedWork::new();
    install_bundle_snapshot_with_background(Some(work.clone()));
    let (router, engine, worker) = mcp_host(model(work.clone())).await;

    let invocation = start(&router, COMPLETE).await;
    let gate = &work.cases[COMPLETE];
    await_interim_and_actual_task(&engine, &invocation, COMPLETE, gate).await;
    assert_held(&router, &engine, &invocation).await;
    gate.release.add_permits(1);
    let completed = poll_until(
        &router,
        &engine,
        "alice",
        &invocation,
        &["completed", "failed", "cancelled"],
    )
    .await;
    assert_eq!(completed["status"], "completed", "{completed}");
    assert_eq!(completed["result"], format!("{FINAL}:{RESULT}:{COMPLETE}"));
    assert_eq!(gate.completed.load(Ordering::SeqCst), 1);
    assert_eq!(gate.final_response.load(Ordering::SeqCst), 1);
    // The existing tools/call helper exercises stateless JSON-RPC over the legacy SSE response;
    // there is no separate agent-name tool or invented blocking invocation API.
    let repeated = call_tool(
        &router,
        "alice",
        "agent_get",
        json!({"invocationId":invocation}),
    )
    .await;
    assert_eq!(repeated["structuredContent"], completed);
    let events = stream_events(&engine, &invocation).await;
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "session.completed")
            .count(),
        1
    );

    // Cancellation settles the same real held path; releasing a late producer must never
    // replace its terminal cancellation with the scripted success response.
    let cancelled_id = start(&router, CANCEL).await;
    let cancelled_gate = &work.cases[CANCEL];
    let task_run =
        await_interim_and_actual_task(&engine, &cancelled_id, CANCEL, cancelled_gate).await;
    assert_held(&router, &engine, &cancelled_id).await;
    call_tool(
        &router,
        "alice",
        "agent_cancel",
        json!({"invocationId":cancelled_id}),
    )
    .await;
    let cancelled = poll_until(
        &router,
        &engine,
        "alice",
        &cancelled_id,
        &["cancelled", "failed", "completed"],
    )
    .await;
    assert_eq!(cancelled["status"], "cancelled", "{cancelled}");
    assert!(cancelled.get("result").is_none());
    cancelled_gate.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !engine
            .store()
            .get_run(&task_run)
            .await
            .unwrap()
            .status
            .is_terminal()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fixture-owned background producer must settle after cancellation or release");
    let stable = call_tool(
        &router,
        "alice",
        "agent_get",
        json!({"invocationId":cancelled_id}),
    )
    .await;
    assert_eq!(stable["structuredContent"], cancelled);
    assert_eq!(cancelled_gate.final_response.load(Ordering::SeqCst), 0);
    let history = engine
        .store()
        .list_events(&cancelled_id, 0, 10_000)
        .await
        .unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event.data, adam_workflow::EventData::RunCancelled { .. }))
            .count(),
        1
    );
    worker.shutdown().await;
}
