//! eve's generated-program runtime for the provided `workflow` tool.
//!
//! The model authors an async JavaScript function body; this crate runs it in an isolated,
//! side-effect-free sandbox whose only host bridge is `ctx.agent(name, input)`. A bridge call the
//! owner has not answered yet *parks*: the run stops once nothing else can progress, the owner
//! gets every unresolved call back, dispatches the children it allows, and the program is
//! replayed with those resolutions consumed in request order. That is exactly the shape of eve's
//! `execution/dynamic-workflow/*` plus `shared/workflow-sandbox.ts`, whose sandbox is
//! `@ai-sdk/code-mode`; adam's is QuickJS through the `rquickjs` crate, so no JavaScript source
//! ships in this repository — only the model's program text, at runtime.
//!
//! ```no_run
//! # use adam_workflow_program::{JsProgramOptions, WorkflowProgramOwner, run_js_program};
//! # async fn run(owner: &dyn WorkflowProgramOwner) {
//! let output = run_js_program(
//!     "return await ctx.agent(\"researcher\", { message: \"Describe the task\" });",
//!     owner,
//!     JsProgramOptions {
//!         max_subagents: Some(4),
//!     },
//! )
//! .await;
//! # let _ = output;
//! # }
//! ```

pub mod continuation;
pub mod error;
pub mod program_step;
pub mod sandbox;
pub mod schema;
pub mod security_step;
pub mod workflow;

pub use continuation::{
    WORKFLOW_SANDBOX_INTERRUPT_TYPE, WorkflowSandboxContinuation, WorkflowSandboxInterrupt,
    WorkflowSandboxPendingInterruption, WorkflowSandboxResolution, WorkflowSandboxResolutionRecord,
    get_workflow_sandbox_pending_interrupts,
};
pub use error::ProgramError;
pub use program_step::{
    SandboxStepRunner, WorkflowProgramResume, WorkflowProgramStepInput, WorkflowProgramStepOutcome,
    WorkflowProgramStepRunner, run_workflow_program_step,
};
pub use sandbox::{
    MAX_WORKFLOW_PROGRAM_SOURCE_BYTES, WorkflowSandboxOptions, WorkflowSandboxResult,
    continue_workflow_sandbox_interrupt, run_workflow_sandbox, wrap_workflow_program,
};
pub use schema::{
    DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS, MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS,
    WORKFLOW_PROGRAM_BRIDGE_REQUEST_LIMIT, WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND,
    WorkflowProgramAgentCall, WorkflowProgramAgentCallInput, WorkflowProgramCallInterrupt,
    WorkflowProgramContinuationSecurity, WorkflowProgramInput, WorkflowProgramOptions,
    parse_workflow_program_max_subagents, parse_workflow_program_options,
    parse_workflow_program_output, read_workflow_program_agent_call,
    read_workflow_program_call_interrupt,
};
pub use security_step::{
    WORKFLOW_PROGRAM_CONTINUATION_MAX_AGE_MS, create_workflow_program_continuation_security,
};
pub use workflow::{JsProgramOptions, WorkflowProgramOwner, run_js_program, run_js_program_with};
