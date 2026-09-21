//! eve's `execution/dynamic-workflow/program-step.scenario.test.ts`, ported 1:1: the real
//! sandbox, driven exactly as the durable step drives it.

use std::sync::Mutex;

use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;
use adam_workflow_program::{
    JsProgramOptions, MAX_WORKFLOW_PROGRAM_SOURCE_BYTES, ProgramError, WorkflowProgramAgentCall,
    WorkflowProgramContinuationSecurity, WorkflowProgramInput, WorkflowProgramOwner,
    WorkflowProgramResume, WorkflowProgramStepInput, WorkflowProgramStepOutcome,
    WorkflowSandboxResolution, read_workflow_program_agent_call,
    read_workflow_program_call_interrupt, run_js_program, run_workflow_program_step,
};
use serde_json::json;

fn continuation_security() -> WorkflowProgramContinuationSecurity {
    WorkflowProgramContinuationSecurity {
        max_age_ms: Some(60_000),
        signing_key: "workflow-program-scenario-test-signing-key".to_string(),
    }
}

fn program(js: &str, max_subagents: u32) -> WorkflowProgramInput {
    WorkflowProgramInput {
        continuation_security: continuation_security(),
        js: js.to_string(),
        max_subagents,
    }
}

fn agent_calls(pending: &[adam_workflow_program::WorkflowSandboxInterrupt]) -> Vec<JsonValue> {
    pending
        .iter()
        .map(|entry| {
            let payload = read_workflow_program_call_interrupt(&entry.payload).unwrap();
            let call = read_workflow_program_agent_call(&payload.tool_input).unwrap();
            serde_json::to_value(call).unwrap()
        })
        .collect()
}

#[test]
fn returns_pure_json_and_reports_syntax_failures() {
    let outcome = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "pure".to_string(),
        program: program("return { answer: 42, nested: [\"ok\"] };", 10),
        resume: None,
    })
    .unwrap();
    let WorkflowProgramStepOutcome::Completed { output } = outcome else {
        panic!("expected a completed program");
    };
    assert_eq!(output, json!({ "answer": 42, "nested": ["ok"] }));

    let error = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "syntax".to_string(),
        program: program("return (", 10),
        resume: None,
    })
    .unwrap_err();
    assert!(!error.to_string().is_empty());
}

#[test]
fn continues_parallel_calls_in_request_order_and_then_runs_a_dependent_call() {
    let input = program(
        r#"
const pair = await Promise.all([
  ctx.agent("researcher", { message: "alpha" }),
  ctx.agent("reviewer", { message: "beta" }),
]);
return ctx.agent("researcher", { message: pair.join("|") });"#,
        10,
    );
    let first = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "dependent".to_string(),
        program: input.clone(),
        resume: None,
    })
    .unwrap();
    let WorkflowProgramStepOutcome::Interrupted {
        interrupt: first_interrupt,
        pending,
    } = first
    else {
        panic!("expected the initial calls");
    };
    assert_eq!(
        agent_calls(&pending),
        vec![
            json!({ "input": { "message": "alpha" }, "target": "researcher" }),
            json!({ "input": { "message": "beta" }, "target": "reviewer" }),
        ]
    );

    let second = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "dependent".to_string(),
        program: input.clone(),
        resume: Some(WorkflowProgramResume {
            interrupt: *first_interrupt,
            resolutions: vec![
                WorkflowSandboxResolution::Completed {
                    output: JsonValue::from("A"),
                },
                WorkflowSandboxResolution::Completed {
                    output: JsonValue::from("B"),
                },
            ],
        }),
    })
    .unwrap();
    let WorkflowProgramStepOutcome::Interrupted {
        interrupt: second_interrupt,
        pending,
    } = second
    else {
        panic!("expected the dependent call");
    };
    assert_eq!(
        agent_calls(&pending),
        vec![json!({ "input": { "message": "A|B" }, "target": "researcher" })]
    );

    let third = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "dependent".to_string(),
        program: input,
        resume: Some(WorkflowProgramResume {
            interrupt: *second_interrupt,
            resolutions: vec![WorkflowSandboxResolution::Completed {
                output: json!({ "done": true }),
            }],
        }),
    })
    .unwrap();
    let WorkflowProgramStepOutcome::Completed { output } = third else {
        panic!("expected a completed program");
    };
    assert_eq!(output, json!({ "done": true }));
}

#[test]
fn lets_generated_code_catch_a_failed_child() {
    let input = program(
        r#"
try {
  await ctx.agent("researcher", { message: "fail" });
  return "unexpected";
} catch (error) {
  return { caught: error.message };
}"#,
        10,
    );
    let first = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "failure".to_string(),
        program: input.clone(),
        resume: None,
    })
    .unwrap();
    let WorkflowProgramStepOutcome::Interrupted { interrupt, .. } = first else {
        panic!("expected an agent call");
    };
    let second = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "failure".to_string(),
        program: input,
        resume: Some(WorkflowProgramResume {
            interrupt: *interrupt,
            resolutions: vec![WorkflowSandboxResolution::Failed {
                error: "child failed".to_string(),
            }],
        }),
    })
    .unwrap();
    let WorkflowProgramStepOutcome::Completed { output } = second else {
        panic!("expected a completed program");
    };
    assert_eq!(output, json!({ "caught": "child failed" }));
}

struct CountingOwner {
    calls: Mutex<usize>,
}

impl WorkflowProgramOwner for CountingOwner {
    fn call_id(&self) -> &str {
        "policy"
    }
    fn throw_if_aborted(&self) -> Result<(), ProgramError> {
        Ok(())
    }
    fn agent<'a>(
        &'a self,
        _call: &'a WorkflowProgramAgentCall,
    ) -> BoxFuture<'a, Result<JsonValue, String>> {
        Box::pin(async move {
            *self.calls.lock().unwrap() += 1;
            Ok(JsonValue::from("ok"))
        })
    }
}

#[tokio::test]
async fn enforces_the_total_call_budget_through_the_real_sandbox() {
    let owner = CountingOwner {
        calls: Mutex::new(0),
    };
    let output = run_js_program(
        r#"
try {
  await ctx.agent("researcher", { message: "one" });
  await ctx.agent("researcher", { message: "two" });
  return "unexpected";
} catch (error) {
  return error.message;
}"#,
        &owner,
        JsProgramOptions {
            max_subagents: Some(1),
        },
    )
    .await
    .unwrap();
    assert!(
        output
            .as_str()
            .unwrap_or_default()
            .contains("WORKFLOW_PROGRAM_SUBAGENT_LIMIT_REACHED"),
        "{output}"
    );
    assert_eq!(*owner.calls.lock().unwrap(), 1);
}

#[test]
fn rejects_oversized_source_and_tampered_continuations() {
    let oversized = format!(
        "return {};",
        serde_json::to_string(&"x".repeat(MAX_WORKFLOW_PROGRAM_SOURCE_BYTES + 1)).unwrap()
    );
    let error = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "large".to_string(),
        program: program(&oversized, 10),
        resume: None,
    })
    .unwrap_err();
    let message = error.to_string().to_lowercase();
    assert!(
        message.contains("source") || message.contains("large") || message.contains("bytes"),
        "{error}"
    );

    let input = program("return ctx.agent(\"researcher\", { message: \"x\" });", 10);
    let first = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "tamper".to_string(),
        program: input.clone(),
        resume: None,
    })
    .unwrap();
    let WorkflowProgramStepOutcome::Interrupted {
        mut interrupt,
        pending: _,
    } = first
    else {
        panic!("expected an agent call");
    };
    interrupt.continuation.auth.signature.push('x');
    let error = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "tamper".to_string(),
        program: input,
        resume: Some(WorkflowProgramResume {
            interrupt: *interrupt,
            resolutions: vec![WorkflowSandboxResolution::Completed {
                output: JsonValue::from("no"),
            }],
        }),
    })
    .unwrap_err();
    assert!(error.to_string().contains("authenticity"), "{error}");
}

/// A program that never makes a bridge call but can never settle is a deadlock, not a park.
#[test]
fn reports_a_program_that_can_never_settle() {
    let error = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "deadlock".to_string(),
        program: program("return new Promise(() => {});", 10),
        resume: None,
    })
    .unwrap_err();
    assert!(
        error.to_string().contains("contains no pending agent call"),
        "{error}"
    );
}

/// The sandbox has no host globals: no timers, no I/O, no module loader.
#[test]
fn exposes_no_host_capabilities_to_generated_code() {
    for probe in [
        "return typeof setTimeout;",
        "return typeof fetch;",
        "return typeof require;",
        "return typeof process;",
        "return typeof globalThis.tools;",
    ] {
        let outcome = run_workflow_program_step(WorkflowProgramStepInput {
            call_id: "probe".to_string(),
            program: program(probe, 10),
            resume: None,
        })
        .unwrap();
        let WorkflowProgramStepOutcome::Completed { output } = outcome else {
            panic!("expected a completed probe");
        };
        assert_eq!(output, JsonValue::from("undefined"), "{probe}");
    }
}

/// A runaway program is stopped rather than hanging the owner's turn.
#[test]
fn stops_a_runaway_program() {
    let error = run_workflow_program_step(WorkflowProgramStepInput {
        call_id: "runaway".to_string(),
        program: program("while (true) {}", 10),
        resume: None,
    })
    .unwrap_err();
    assert!(error.to_string().contains("execution budget"), "{error}");
}
