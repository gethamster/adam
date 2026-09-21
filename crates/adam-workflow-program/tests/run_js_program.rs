//! eve's `execution/dynamic-workflow/workflow.test.ts`, ported 1:1.
//!
//! eve mocks `runWorkflowProgramStep` with vitest; adam injects the same seam through
//! [`WorkflowProgramStepRunner`], so these tests exercise the owner loop alone.

use std::sync::Mutex;

use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;
use adam_workflow_program::{
    JsProgramOptions, MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS, ProgramError,
    WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND, WorkflowProgramAgentCall, WorkflowProgramCallInterrupt,
    WorkflowProgramOwner, WorkflowProgramStepInput, WorkflowProgramStepOutcome,
    WorkflowProgramStepRunner, WorkflowSandboxContinuation, WorkflowSandboxInterrupt,
    WorkflowSandboxPendingInterruption, WorkflowSandboxResolution, run_js_program_with,
};
use serde_json::json;

fn interrupt(message: &str) -> WorkflowSandboxInterrupt {
    let payload = WorkflowProgramCallInterrupt {
        kind: WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND.to_string(),
        task: None,
        tool_input: json!({ "input": { "message": message }, "target": "researcher" }),
        tool_name: "agent".to_string(),
    };
    let pending = WorkflowSandboxPendingInterruption {
        input: payload.tool_input.clone(),
        interrupt_id: format!("interrupt-{message}"),
        payload: payload.clone(),
        run_interruption_id: format!("run-{message}"),
        tool_call_id: format!("call-{message}"),
        tool_name: "agent".to_string(),
    };
    let continuation = WorkflowSandboxContinuation {
        auth: adam_workflow_program::continuation::WorkflowSandboxContinuationAuth {
            issued_at_ms: 0,
            signature: String::new(),
        },
        js: "return 1".to_string(),
        outer_tool_call_id: "workflow-call".to_string(),
        pending_interruptions: vec![pending.clone()],
        resolutions: Vec::new(),
    };
    WorkflowSandboxInterrupt {
        continuation,
        input: pending.input.clone(),
        interrupt_id: pending.interrupt_id.clone(),
        outer_tool_call_id: "workflow-call".to_string(),
        payload,
        tool_call_id: pending.tool_call_id.clone(),
        tool_name: "agent".to_string(),
        interrupt_type: adam_workflow_program::WORKFLOW_SANDBOX_INTERRUPT_TYPE.to_string(),
    }
}

#[derive(Default)]
struct ScriptedRunner {
    script: Mutex<Vec<WorkflowProgramStepOutcome>>,
    seen: Mutex<Vec<WorkflowProgramStepInput>>,
}

impl ScriptedRunner {
    fn new(script: Vec<WorkflowProgramStepOutcome>) -> Self {
        ScriptedRunner {
            script: Mutex::new(script),
            seen: Mutex::new(Vec::new()),
        }
    }
    fn calls(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
    fn last_resolutions(&self) -> Vec<WorkflowSandboxResolution> {
        self.seen
            .lock()
            .unwrap()
            .last()
            .and_then(|input| input.resume.as_ref())
            .map(|resume| resume.resolutions.clone())
            .unwrap_or_default()
    }
}

impl WorkflowProgramStepRunner for ScriptedRunner {
    fn run(
        &self,
        input: WorkflowProgramStepInput,
    ) -> Result<WorkflowProgramStepOutcome, ProgramError> {
        self.seen.lock().unwrap().push(input);
        let mut script = self.script.lock().unwrap();
        if script.is_empty() {
            return Err(ProgramError::message(
                "the scripted runner ran out of steps",
            ));
        }
        Ok(script.remove(0))
    }
}

type AgentFn = Box<dyn Fn(&WorkflowProgramAgentCall) -> Result<JsonValue, String> + Send + Sync>;

struct TestOwner {
    agent: AgentFn,
    calls: Mutex<Vec<WorkflowProgramAgentCall>>,
    cancelled: Mutex<Option<String>>,
}

impl TestOwner {
    fn new(agent: AgentFn) -> Self {
        TestOwner {
            agent,
            calls: Mutex::new(Vec::new()),
            cancelled: Mutex::new(None),
        }
    }
    fn calls(&self) -> Vec<WorkflowProgramAgentCall> {
        self.calls.lock().unwrap().clone()
    }
}

impl WorkflowProgramOwner for TestOwner {
    fn call_id(&self) -> &str {
        "workflow-call"
    }
    fn throw_if_aborted(&self) -> Result<(), ProgramError> {
        match self.cancelled.lock().unwrap().clone() {
            Some(reason) => Err(ProgramError::cancelled(reason)),
            None => Ok(()),
        }
    }
    fn agent<'a>(
        &'a self,
        call: &'a WorkflowProgramAgentCall,
    ) -> BoxFuture<'a, Result<JsonValue, String>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(call.clone());
            (self.agent)(call)
        })
    }
}

fn options() -> JsProgramOptions {
    JsProgramOptions {
        max_subagents: Some(2),
    }
}

#[tokio::test]
async fn delegates_agent_interrupts_and_resumes_the_sandbox() {
    let first = interrupt("one");
    let runner = ScriptedRunner::new(vec![
        WorkflowProgramStepOutcome::Interrupted {
            interrupt: Box::new(first.clone()),
            pending: vec![first],
        },
        WorkflowProgramStepOutcome::Completed {
            output: json!({ "result": "done" }),
        },
    ]);
    let owner = TestOwner::new(Box::new(|_| Ok(json!({ "result": "child" }))));

    let output = run_js_program_with(&runner, "return 1", &owner, options())
        .await
        .unwrap();
    assert_eq!(output, json!({ "result": "done" }));
    let calls = owner.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].target, "researcher");
    assert_eq!(calls[0].input.message, "one");
    assert_eq!(
        runner.last_resolutions(),
        vec![WorkflowSandboxResolution::Completed {
            output: json!({ "result": "child" })
        }]
    );
}

#[tokio::test]
async fn keeps_a_pending_batch_in_flight_until_every_child_settles() {
    let first = interrupt("one");
    let second = interrupt("two");
    let runner = ScriptedRunner::new(vec![
        WorkflowProgramStepOutcome::Interrupted {
            interrupt: Box::new(first.clone()),
            pending: vec![first, second],
        },
        WorkflowProgramStepOutcome::Completed {
            output: json!(["one", "two"]),
        },
    ]);
    let owner = TestOwner::new(Box::new(|call| {
        Ok(JsonValue::from(call.input.message.clone()))
    }));

    let output = run_js_program_with(&runner, "return 1", &owner, options())
        .await
        .unwrap();
    assert_eq!(output, json!(["one", "two"]));
    assert_eq!(owner.calls().len(), 2);
    // Both children settle before the program is resumed: the resume step sees both resolutions
    // and the runner was entered exactly twice.
    assert_eq!(runner.calls(), 2);
    assert_eq!(
        runner.last_resolutions(),
        vec![
            WorkflowSandboxResolution::Completed {
                output: JsonValue::from("one")
            },
            WorkflowSandboxResolution::Completed {
                output: JsonValue::from("two")
            },
        ]
    );
}

#[tokio::test]
async fn returns_catchable_failures_for_failed_children() {
    let first = interrupt("one");
    let runner = ScriptedRunner::new(vec![
        WorkflowProgramStepOutcome::Interrupted {
            interrupt: Box::new(first.clone()),
            pending: vec![first],
        },
        WorkflowProgramStepOutcome::Completed {
            output: JsonValue::from("caught"),
        },
    ]);
    let owner = TestOwner::new(Box::new(|_| Err("child failed".to_string())));

    let output = run_js_program_with(&runner, "return 1", &owner, options())
        .await
        .unwrap();
    assert_eq!(output, JsonValue::from("caught"));
    assert_eq!(
        runner.last_resolutions(),
        vec![WorkflowSandboxResolution::Failed {
            error: "child failed".to_string()
        }]
    );
}

#[tokio::test]
async fn bounds_total_calls_across_resumed_batches() {
    let first = interrupt("one");
    let runner = ScriptedRunner::new(vec![
        WorkflowProgramStepOutcome::Interrupted {
            interrupt: Box::new(first.clone()),
            pending: vec![first.clone()],
        },
        WorkflowProgramStepOutcome::Interrupted {
            interrupt: Box::new(first.clone()),
            pending: vec![first.clone(), first.clone()],
        },
        WorkflowProgramStepOutcome::Completed {
            output: JsonValue::from("limited"),
        },
    ]);
    let counter = Mutex::new(0usize);
    let owner = TestOwner::new(Box::new(move |_| {
        let mut counter = counter.lock().unwrap();
        *counter += 1;
        Ok(JsonValue::from(if *counter == 1 { "one" } else { "two" }))
    }));

    let output = run_js_program_with(&runner, "return 1", &owner, options())
        .await
        .unwrap();
    assert_eq!(output, JsonValue::from("limited"));
    assert_eq!(owner.calls().len(), 2);
    let resolutions = runner.last_resolutions();
    assert_eq!(
        resolutions[0],
        WorkflowSandboxResolution::Completed {
            output: JsonValue::from("two")
        }
    );
    let WorkflowSandboxResolution::Failed { error } = &resolutions[1] else {
        panic!("the over-budget call must fail");
    };
    assert!(
        error.contains("WORKFLOW_PROGRAM_SUBAGENT_LIMIT_REACHED"),
        "{error}"
    );
}

#[tokio::test]
async fn validates_the_trusted_call_budget_before_starting_a_program() {
    let runner = ScriptedRunner::new(Vec::new());
    let owner = TestOwner::new(Box::new(|_| Ok(JsonValue::Null)));
    let error = run_js_program_with(
        &runner,
        "return 1",
        &owner,
        JsProgramOptions {
            max_subagents: Some(MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS + 1),
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("between 1 and 128"), "{error}");
    assert_eq!(runner.calls(), 0);
}

#[tokio::test]
async fn keeps_owner_cancellation_terminal() {
    let first = interrupt("one");
    let runner = ScriptedRunner::new(vec![WorkflowProgramStepOutcome::Interrupted {
        interrupt: Box::new(first.clone()),
        pending: vec![first],
    }]);
    let owner = TestOwner::new(Box::new(|_| Err("child stopped".to_string())));
    *owner.cancelled.lock().unwrap() = None;

    // The child fails *because* the owner was cancelled: the cancellation is observed in the
    // same catch eve rechecks the abort signal in.
    let owner = CancellingOwner {
        inner: owner,
        reason: "owner cancelled".to_string(),
    };
    let error = run_js_program_with(&runner, "return 1", &owner, options())
        .await
        .unwrap_err();
    assert!(error.is_cancelled(), "{error}");
    assert_eq!(error.to_string(), "owner cancelled");
    assert_eq!(runner.calls(), 1);
}

/// An owner that cancels itself the moment its child is asked to run.
struct CancellingOwner {
    inner: TestOwner,
    reason: String,
}

impl WorkflowProgramOwner for CancellingOwner {
    fn call_id(&self) -> &str {
        self.inner.call_id()
    }
    fn throw_if_aborted(&self) -> Result<(), ProgramError> {
        self.inner.throw_if_aborted()
    }
    fn agent<'a>(
        &'a self,
        call: &'a WorkflowProgramAgentCall,
    ) -> BoxFuture<'a, Result<JsonValue, String>> {
        Box::pin(async move {
            *self.inner.cancelled.lock().unwrap() = Some(self.reason.clone());
            self.inner.agent(call).await
        })
    }
}
