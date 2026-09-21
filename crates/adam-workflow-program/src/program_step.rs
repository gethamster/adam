//! Running or resuming the sandbox for one durable workflow
//! (`execution/dynamic-workflow/program-step.ts`).

use adam_protocol::JsonValue;

use crate::continuation::{
    WorkflowSandboxInterrupt, WorkflowSandboxResolution, get_workflow_sandbox_pending_interrupts,
};
use crate::error::ProgramError;
use crate::sandbox::{
    WorkflowSandboxOptions, WorkflowSandboxResult, continue_workflow_sandbox_interrupt,
    run_workflow_sandbox,
};
use crate::schema::{
    WORKFLOW_PROGRAM_BRIDGE_REQUEST_LIMIT, WorkflowProgramInput, parse_workflow_program_output,
    read_workflow_program_call_interrupt,
};

/// What one program step produced.
#[derive(Clone, Debug)]
pub enum WorkflowProgramStepOutcome {
    Completed {
        output: JsonValue,
    },
    Interrupted {
        interrupt: Box<WorkflowSandboxInterrupt>,
        pending: Vec<WorkflowSandboxInterrupt>,
    },
}

impl WorkflowProgramStepOutcome {
    pub fn status(&self) -> &'static str {
        match self {
            WorkflowProgramStepOutcome::Completed { .. } => "completed",
            WorkflowProgramStepOutcome::Interrupted { .. } => "interrupted",
        }
    }
}

/// How a parked program is resumed.
#[derive(Clone, Debug)]
pub struct WorkflowProgramResume {
    pub interrupt: WorkflowSandboxInterrupt,
    pub resolutions: Vec<WorkflowSandboxResolution>,
}

/// One program step's durable input.
#[derive(Clone, Debug)]
pub struct WorkflowProgramStepInput {
    pub call_id: String,
    pub program: WorkflowProgramInput,
    pub resume: Option<WorkflowProgramResume>,
}

/// The seam `run_js_program` drives, so the owner loop can be tested without a sandbox.
pub trait WorkflowProgramStepRunner: Send + Sync {
    fn run(
        &self,
        input: WorkflowProgramStepInput,
    ) -> Result<WorkflowProgramStepOutcome, ProgramError>;
}

/// The real runner: the isolated JavaScript sandbox.
#[derive(Clone, Copy, Debug, Default)]
pub struct SandboxStepRunner;

impl WorkflowProgramStepRunner for SandboxStepRunner {
    fn run(
        &self,
        input: WorkflowProgramStepInput,
    ) -> Result<WorkflowProgramStepOutcome, ProgramError> {
        run_workflow_program_step(input)
    }
}

/// Runs or resumes the side-effect-free JavaScript sandbox for one durable workflow
/// (`runWorkflowProgramStep`).
pub fn run_workflow_program_step(
    input: WorkflowProgramStepInput,
) -> Result<WorkflowProgramStepOutcome, ProgramError> {
    let options = WorkflowSandboxOptions {
        bridge_request_limit: WORKFLOW_PROGRAM_BRIDGE_REQUEST_LIMIT,
        continuation_security: input.program.continuation_security.clone(),
    };
    let raw = match &input.resume {
        None => run_workflow_sandbox(&input.program.js, &input.call_id, &options)?,
        Some(resume) => {
            let mut current = resume.interrupt.clone();
            let mut raw = WorkflowSandboxResult::Interrupted {
                interrupt: Box::new(current.clone()),
            };
            for resolution in &resume.resolutions {
                raw = continue_workflow_sandbox_interrupt(&current, resolution, &options)?;
                let WorkflowSandboxResult::Interrupted { interrupt } = &raw else {
                    break;
                };
                let Some(next) = get_workflow_sandbox_pending_interrupts(interrupt)
                    .into_iter()
                    .next()
                else {
                    return Err(ProgramError::message(
                        "Workflow program continuation contains no pending agent call.",
                    ));
                };
                current = next;
            }
            raw
        }
    };

    match raw {
        WorkflowSandboxResult::Completed { output } => Ok(WorkflowProgramStepOutcome::Completed {
            output: parse_workflow_program_output(Some(output)),
        }),
        WorkflowSandboxResult::Interrupted { interrupt } => {
            let pending = get_workflow_sandbox_pending_interrupts(&interrupt);
            let Some(first) = pending.first().cloned() else {
                return Err(ProgramError::message(
                    "Workflow program continuation contains no pending agent call.",
                ));
            };
            for entry in &pending {
                read_workflow_program_call_interrupt(&entry.payload)?;
            }
            Ok(WorkflowProgramStepOutcome::Interrupted {
                interrupt: Box::new(first),
                pending,
            })
        }
    }
}
