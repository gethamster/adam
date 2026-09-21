//! The side-effect-free JavaScript sandbox a generated program runs in
//! (`shared/workflow-sandbox.ts`, and the `@ai-sdk/code-mode` runtime it delegates to).
//!
//! eve hands the model-authored function body to code-mode, which runs it in an isolated
//! JavaScript runtime with exactly one host bridge (`tools.agent`). A bridge call the host cannot
//! answer yet *parks*: the call's promise never settles, the run stops when nothing else can make
//! progress, and the host gets back every unresolved request plus an authenticated continuation.
//! Resuming replays the same program from its source with the recorded resolutions consumed in
//! request order, so a parked call resolves where it was made.
//!
//! adam reproduces that model on QuickJS (`rquickjs`). The engine is a Rust dependency; no
//! JavaScript ships in this repository. The sandbox has no host globals beyond the ECMAScript
//! ones: no timers, no I/O, no network, no module loader, and the only value that crosses the
//! boundary is JSON.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use adam_protocol::JsonValue;
use rquickjs::promise::PromiseState;
use rquickjs::{Context, Ctx, Function, Object, Persistent, Promise, Runtime, Value};

use crate::continuation::{
    WORKFLOW_SANDBOX_INTERRUPT_TYPE, WorkflowSandboxContinuation, WorkflowSandboxContinuationAuth,
    WorkflowSandboxInterrupt, WorkflowSandboxPendingInterruption, WorkflowSandboxResolution,
    WorkflowSandboxResolutionRecord,
};
use crate::error::ProgramError;
use crate::schema::{
    WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND, WorkflowProgramCallInterrupt,
    WorkflowProgramContinuationSecurity,
};

/// Largest program source the sandbox accepts, in bytes.
pub const MAX_WORKFLOW_PROGRAM_SOURCE_BYTES: usize = 256 * 1024;
/// Memory ceiling for one program run.
const WORKFLOW_PROGRAM_MEMORY_LIMIT_BYTES: usize = 64 * 1024 * 1024;
/// Interrupt-handler ticks one program run may burn before it is stopped as runaway.
const WORKFLOW_PROGRAM_INTERRUPT_BUDGET: u64 = 250_000;

/// Execution policy for one sandbox run (`createWorkflowSandboxOptions`).
#[derive(Clone, Debug)]
pub struct WorkflowSandboxOptions {
    pub bridge_request_limit: usize,
    pub continuation_security: WorkflowProgramContinuationSecurity,
}

/// What one sandbox run produced (`unwrapWorkflowSandboxResult`).
#[derive(Clone, Debug)]
pub enum WorkflowSandboxResult {
    Completed {
        output: JsonValue,
    },
    Interrupted {
        interrupt: Box<WorkflowSandboxInterrupt>,
    },
}

/// Runs a fresh program (`createWorkflowSandboxTool(...).execute`).
pub fn run_workflow_sandbox(
    js: &str,
    outer_tool_call_id: &str,
    options: &WorkflowSandboxOptions,
) -> Result<WorkflowSandboxResult, ProgramError> {
    replay(js, outer_tool_call_id, &[], options)
}

/// Records one resolution against a parked call and replays the program
/// (`continueWorkflowSandboxInterrupt`).
pub fn continue_workflow_sandbox_interrupt(
    interrupt: &WorkflowSandboxInterrupt,
    resolution: &WorkflowSandboxResolution,
    options: &WorkflowSandboxOptions,
) -> Result<WorkflowSandboxResult, ProgramError> {
    interrupt
        .continuation
        .verify(&options.continuation_security, None)?;
    let run_interruption_id = interrupt
        .continuation
        .pending_interruptions
        .iter()
        .find(|pending| pending.interrupt_id == interrupt.interrupt_id)
        .map(|pending| pending.run_interruption_id.clone())
        .ok_or_else(|| {
            ProgramError::message("Workflow program continuation has no matching parked call.")
        })?;
    let mut resolutions = interrupt.continuation.resolutions.clone();
    if !resolutions
        .iter()
        .any(|record| record.run_interruption_id == run_interruption_id)
    {
        resolutions.push(WorkflowSandboxResolutionRecord {
            resolution: resolution.clone(),
            run_interruption_id,
        });
    }
    replay(
        &interrupt.continuation.js,
        &interrupt.continuation.outer_tool_call_id,
        &resolutions,
        options,
    )
}

/// The wrapper eve puts around the model's function body (`wrapWorkflowProgram`).
pub fn wrap_workflow_program(source: &str) -> String {
    format!(
        "return await (async (ctx) => {{\n{source}\n}})(Object.freeze({{\n  agent: (target, input) => tools.agent({{ target, input }}),\n}}));"
    )
}

/// One bridge request the current replay made.
struct BridgeRequest {
    input: JsonValue,
    index: usize,
}

fn replay(
    js: &str,
    outer_tool_call_id: &str,
    resolutions: &[WorkflowSandboxResolutionRecord],
    options: &WorkflowSandboxOptions,
) -> Result<WorkflowSandboxResult, ProgramError> {
    if js.len() > MAX_WORKFLOW_PROGRAM_SOURCE_BYTES {
        return Err(ProgramError::message(format!(
            "Workflow program source is too large: {} bytes exceeds the {MAX_WORKFLOW_PROGRAM_SOURCE_BYTES} byte limit.",
            js.len()
        )));
    }
    let outcome = execute(js, outer_tool_call_id, resolutions, options)?;
    let requests = outcome.requests;
    let pending_interruptions: Vec<WorkflowSandboxPendingInterruption> = requests
        .iter()
        .map(|request| pending_interruption(outer_tool_call_id, request))
        .collect();
    match outcome.settled {
        Settled::Completed(output) => Ok(WorkflowSandboxResult::Completed { output }),
        Settled::Failed(error) => Err(ProgramError::message(error)),
        Settled::Pending => {
            let resolved: Vec<&str> = resolutions
                .iter()
                .map(|record| record.run_interruption_id.as_str())
                .collect();
            let Some(first) = pending_interruptions
                .iter()
                .find(|pending| !resolved.contains(&pending.run_interruption_id.as_str()))
                .cloned()
            else {
                return Err(ProgramError::message(
                    "Workflow program continuation contains no pending agent call.",
                ));
            };
            let mut continuation = WorkflowSandboxContinuation {
                auth: WorkflowSandboxContinuationAuth {
                    issued_at_ms: 0,
                    signature: String::new(),
                },
                js: js.to_string(),
                outer_tool_call_id: outer_tool_call_id.to_string(),
                pending_interruptions,
                resolutions: resolutions.to_vec(),
            };
            continuation.sign(&options.continuation_security, 0);
            Ok(WorkflowSandboxResult::Interrupted {
                interrupt: Box::new(WorkflowSandboxInterrupt {
                    input: first.input.clone(),
                    interrupt_id: first.interrupt_id.clone(),
                    outer_tool_call_id: outer_tool_call_id.to_string(),
                    payload: first.payload.clone(),
                    tool_call_id: first.tool_call_id.clone(),
                    tool_name: first.tool_name.clone(),
                    interrupt_type: WORKFLOW_SANDBOX_INTERRUPT_TYPE.to_string(),
                    continuation,
                }),
            })
        }
    }
}

fn pending_interruption(
    outer_tool_call_id: &str,
    request: &BridgeRequest,
) -> WorkflowSandboxPendingInterruption {
    WorkflowSandboxPendingInterruption {
        input: request.input.clone(),
        interrupt_id: format!("{outer_tool_call_id}:interrupt:{}", request.index),
        payload: WorkflowProgramCallInterrupt {
            kind: WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND.to_string(),
            task: None,
            tool_input: request.input.clone(),
            tool_name: "agent".to_string(),
        },
        run_interruption_id: format!("{outer_tool_call_id}:{}", request.index),
        tool_call_id: format!("{outer_tool_call_id}:agent:{}", request.index),
        tool_name: "agent".to_string(),
    }
}

enum Settled {
    Completed(JsonValue),
    Failed(String),
    Pending,
}

struct ExecutionOutcome {
    requests: Vec<BridgeRequest>,
    settled: Settled,
}

/// Bridge state shared between the host function and the driver.
#[derive(Default)]
struct BridgeState {
    requests: Vec<BridgeRequest>,
    over_limit: bool,
}

fn execute(
    js: &str,
    outer_tool_call_id: &str,
    resolutions: &[WorkflowSandboxResolutionRecord],
    options: &WorkflowSandboxOptions,
) -> Result<ExecutionOutcome, ProgramError> {
    let runtime = Runtime::new().map_err(|error| sandbox_error("start", &error))?;
    runtime.set_memory_limit(WORKFLOW_PROGRAM_MEMORY_LIMIT_BYTES);
    let interrupted = Arc::new(AtomicBool::new(false));
    let ticks = Arc::new(AtomicU64::new(0));
    {
        let interrupted = interrupted.clone();
        let ticks = ticks.clone();
        runtime.set_interrupt_handler(Some(Box::new(move || {
            if ticks.fetch_add(1, Ordering::Relaxed) < WORKFLOW_PROGRAM_INTERRUPT_BUDGET {
                return false;
            }
            interrupted.store(true, Ordering::Relaxed);
            true
        })));
    }
    let context = Context::full(&runtime).map_err(|error| sandbox_error("start", &error))?;
    let state: Rc<RefCell<BridgeState>> = Rc::new(RefCell::new(BridgeState::default()));
    let resolutions: Rc<Vec<WorkflowSandboxResolutionRecord>> = Rc::new(resolutions.to_vec());
    let source = format!(
        "(async function (tools) {{\n{}\n}})",
        wrap_workflow_program(js)
    );
    let prefix = outer_tool_call_id.to_string();
    let limit = options.bridge_request_limit;

    let started: Result<Persistent<Promise>, ProgramError> = context.with(|ctx| {
        let agent = agent_bridge(&ctx, state.clone(), resolutions.clone(), prefix, limit)
            .map_err(|error| sandbox_error("start", &error))?;
        let tools = Object::new(ctx.clone()).map_err(|error| sandbox_error("start", &error))?;
        tools
            .set("agent", agent)
            .map_err(|error| sandbox_error("start", &error))?;
        let program: Function = ctx
            .eval(source.as_bytes())
            .map_err(|error| eval_error(&ctx, &error))?;
        let value: Value = program
            .call((tools,))
            .map_err(|error| eval_error(&ctx, &error))?;
        let promise = Promise::from_value(value)
            .map_err(|_| ProgramError::message("Workflow program did not produce a promise."))?;
        Ok(Persistent::save(&ctx, promise))
    });
    let started = match started {
        Ok(started) => started,
        Err(error) => {
            return Err(if interrupted.load(Ordering::Relaxed) {
                execution_budget_error()
            } else {
                error
            });
        }
    };

    loop {
        match runtime.execute_pending_job() {
            Ok(true) => continue,
            Ok(false) => break,
            Err(exception) => {
                let message = exception.0.with(|ctx| describe_thrown(&ctx, ctx.catch()));
                return Err(ProgramError::message(message));
            }
        }
    }
    if interrupted.load(Ordering::Relaxed) {
        return Err(execution_budget_error());
    }
    if state.borrow().over_limit {
        return Err(ProgramError::message(format!(
            "Workflow program exceeded the bridge request limit of {limit}."
        )));
    }

    let settled = context.with(|ctx| -> Result<Settled, ProgramError> {
        let promise = started
            .clone()
            .restore(&ctx)
            .map_err(|error| sandbox_error("finish", &error))?;
        match promise.state() {
            PromiseState::Pending => Ok(Settled::Pending),
            PromiseState::Resolved => {
                let value: Value = promise
                    .result::<Value>()
                    .transpose()
                    .map_err(|error| eval_error(&ctx, &error))?
                    .unwrap_or_else(|| Value::new_undefined(ctx.clone()));
                Ok(Settled::Completed(to_json(&ctx, value)?))
            }
            PromiseState::Rejected => {
                let error = promise
                    .result::<Value>()
                    .transpose()
                    .err()
                    .map(|error| eval_error(&ctx, &error))
                    .unwrap_or_else(|| ProgramError::message("Workflow program failed."));
                Ok(Settled::Failed(error.to_string()))
            }
        }
    })?;

    let requests = std::mem::take(&mut state.borrow_mut().requests);
    Ok(ExecutionOutcome { requests, settled })
}

fn agent_bridge<'js>(
    ctx: &Ctx<'js>,
    state: Rc<RefCell<BridgeState>>,
    resolutions: Rc<Vec<WorkflowSandboxResolutionRecord>>,
    prefix: String,
    limit: usize,
) -> rquickjs::Result<Function<'js>> {
    Function::new(
        ctx.clone(),
        move |ctx: Ctx<'js>, input: Value<'js>| -> rquickjs::Result<Value<'js>> {
            let json = json_of(&ctx, input)?;
            let index = {
                let mut state = state.borrow_mut();
                if state.requests.len() >= limit {
                    state.over_limit = true;
                    return Err(ctx.throw(Value::from_string(rquickjs::String::from_str(
                        ctx.clone(),
                        "Workflow program exceeded its bridge request limit.",
                    )?)));
                }
                let index = state.requests.len();
                state.requests.push(BridgeRequest { input: json, index });
                index
            };
            let run_interruption_id = format!("{prefix}:{index}");
            let (promise, resolve, reject) = Promise::new(&ctx)?;
            match resolutions
                .iter()
                .find(|record| record.run_interruption_id == run_interruption_id)
                .map(|record| &record.resolution)
            {
                Some(WorkflowSandboxResolution::Completed { output }) => {
                    let value = from_json(&ctx, output)?;
                    resolve.call::<_, ()>((value,))?;
                }
                Some(WorkflowSandboxResolution::Failed { error }) => {
                    let thrown = rquickjs::Exception::from_message(ctx.clone(), error)?;
                    reject.call::<_, ()>((thrown,))?;
                }
                // Unresolved: the promise parks forever and the run stops when nothing else can
                // progress, exactly as `requestCodeModeInterrupt` parks a code-mode bridge call.
                None => {}
            }
            Ok(promise.into_value())
        },
    )
}

fn json_of<'js>(ctx: &Ctx<'js>, value: Value<'js>) -> rquickjs::Result<JsonValue> {
    let Some(text) = ctx.json_stringify(value)? else {
        return Ok(JsonValue::Null);
    };
    let text = text.to_string()?;
    Ok(serde_json::from_str(&text).unwrap_or(JsonValue::Null))
}

fn from_json<'js>(ctx: &Ctx<'js>, value: &JsonValue) -> rquickjs::Result<Value<'js>> {
    ctx.json_parse(serde_json::to_string(value).unwrap_or_else(|_| "null".to_string()))
}

fn to_json<'js>(ctx: &Ctx<'js>, value: Value<'js>) -> Result<JsonValue, ProgramError> {
    json_of(ctx, value).map_err(|error| eval_error(ctx, &error))
}

fn execution_budget_error() -> ProgramError {
    ProgramError::message("Workflow program exceeded its execution budget and was stopped.")
}

fn sandbox_error(stage: &str, error: &rquickjs::Error) -> ProgramError {
    ProgramError::message(format!(
        "Workflow program sandbox failed to {stage}: {error}"
    ))
}

/// Turns a thrown JavaScript value into the message eve's `toErrorMessage` would produce.
fn eval_error(ctx: &Ctx<'_>, error: &rquickjs::Error) -> ProgramError {
    if !matches!(error, rquickjs::Error::Exception) {
        return ProgramError::message(error.to_string());
    }
    let thrown = ctx.catch();
    ProgramError::message(describe_thrown(ctx, thrown))
}

fn describe_thrown<'js>(ctx: &Ctx<'js>, thrown: Value<'js>) -> String {
    if let Some(exception) = thrown.as_exception() {
        let message = exception.message().unwrap_or_default();
        if !message.is_empty() {
            return message;
        }
        return exception.to_string();
    }
    if let Some(object) = thrown.as_object()
        && let Ok(Some(message)) = object.get::<_, Option<String>>("message")
        && !message.is_empty()
    {
        return message;
    }
    ctx.json_stringify(thrown)
        .ok()
        .flatten()
        .and_then(|text| text.to_string().ok())
        .unwrap_or_else(|| "Workflow program failed.".to_string())
}
