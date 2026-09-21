//! The owner-side loop that runs a model-generated program
//! (`execution/dynamic-workflow/workflow.ts`).

use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;

use crate::continuation::WorkflowSandboxResolution;
use crate::error::ProgramError;
use crate::program_step::{
    SandboxStepRunner, WorkflowProgramResume, WorkflowProgramStepInput, WorkflowProgramStepOutcome,
    WorkflowProgramStepRunner,
};
use crate::schema::{
    DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS, WorkflowProgramAgentCall, WorkflowProgramInput,
    parse_workflow_program_max_subagents, read_workflow_program_agent_call,
    read_workflow_program_call_interrupt,
};
use crate::security_step::create_workflow_program_continuation_security;

/// The owner a program's `ctx.agent()` calls are dispatched through.
///
/// eve passes the whole `WorkflowToolContext`; adam narrows it to what the program runtime
/// actually uses so the runtime crate stays independent of the session tier.
pub trait WorkflowProgramOwner: Send + Sync {
    /// The owning tool call's id, used as the sandbox's outer tool-call id.
    fn call_id(&self) -> &str;
    /// Fails with the owner's cancellation reason once the owner is cancelled
    /// (`ctx.abortSignal.throwIfAborted()`).
    fn throw_if_aborted(&self) -> Result<(), ProgramError>;
    /// Invokes one child agent. The owner applies its own availability and authorization checks.
    fn agent<'a>(
        &'a self,
        call: &'a WorkflowProgramAgentCall,
    ) -> BoxFuture<'a, Result<JsonValue, String>>;
}

/// Limits for one program run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JsProgramOptions {
    /// Maximum child-agent calls, from 1 to 128. Defaults to 100.
    pub max_subagents: Option<u32>,
}

/// Runs a model-generated JavaScript function body inside an isolated workflow sandbox
/// (`runJsProgram`).
pub async fn run_js_program(
    js: &str,
    owner: &dyn WorkflowProgramOwner,
    options: JsProgramOptions,
) -> Result<JsonValue, ProgramError> {
    run_js_program_with(&SandboxStepRunner, js, owner, options).await
}

/// [`run_js_program`] against an injected step runner.
pub async fn run_js_program_with(
    runner: &dyn WorkflowProgramStepRunner,
    js: &str,
    owner: &dyn WorkflowProgramOwner,
    options: JsProgramOptions,
) -> Result<JsonValue, ProgramError> {
    let normalized = parse_workflow_program_max_subagents(
        options
            .max_subagents
            .unwrap_or(DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS),
    )?;
    let program = WorkflowProgramInput {
        continuation_security: create_workflow_program_continuation_security(),
        js: js.to_string(),
        max_subagents: normalized.max_subagents,
    };
    let base = WorkflowProgramStepInput {
        call_id: owner.call_id().to_string(),
        program,
        resume: None,
    };
    let mut outcome = runner.run(base.clone())?;
    let mut calls = 0u32;
    loop {
        let WorkflowProgramStepOutcome::Interrupted { interrupt, pending } = outcome else {
            break;
        };
        owner.throw_if_aborted()?;
        let mut requests = Vec::with_capacity(pending.len());
        for entry in &pending {
            let payload = read_workflow_program_call_interrupt(&entry.payload)?;
            let call = read_workflow_program_agent_call(&payload.tool_input)?;
            let invocation_index = calls;
            calls = calls.saturating_add(1);
            requests.push((invocation_index, call));
        }
        let resolutions = futures::future::join_all(requests.iter().map(
            |(invocation_index, call)| async move {
                if *invocation_index >= base.program.max_subagents {
                    return (
                        WorkflowSandboxResolution::Failed {
                            error: format!(
                                "WORKFLOW_PROGRAM_SUBAGENT_LIMIT_REACHED: workflow may invoke at most {} agents; \"{}\" was not called.",
                                base.program.max_subagents, call.target
                            ),
                        },
                        false,
                    );
                }
                match owner.agent(call).await {
                    Ok(output) => (WorkflowSandboxResolution::Completed { output }, false),
                    Err(error) => (WorkflowSandboxResolution::Failed { error }, true),
                }
            },
        ))
        .await;
        let mut settled = Vec::with_capacity(resolutions.len());
        for (resolution, from_child_failure) in resolutions {
            if from_child_failure {
                // eve rechecks the owner's abort signal inside `ctx.agent`'s catch, so a child
                // that failed *because* the owner was cancelled ends the program instead of
                // becoming a value the generated code can catch.
                owner.throw_if_aborted()?;
            }
            settled.push(resolution);
        }
        outcome = runner.run(WorkflowProgramStepInput {
            resume: Some(WorkflowProgramResume {
                interrupt: *interrupt,
                resolutions: settled,
            }),
            ..base.clone()
        })?;
    }
    match outcome {
        WorkflowProgramStepOutcome::Completed { output } => Ok(output),
        WorkflowProgramStepOutcome::Interrupted { .. } => unreachable!("loop exits on completion"),
    }
}
