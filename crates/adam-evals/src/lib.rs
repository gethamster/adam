//! `adam-evals`: eve's eval framework (`packages/eve/src/evals/*`), ported to Rust.
//!
//! Module names mirror eve's files so the port stays reviewable:
//!
//! | adam module | eve file |
//! | --- | --- |
//! | [`types`] | `evals/types.ts` |
//! | `match` | `evals/match.ts` |
//! | [`define_eval`](mod@define_eval) / [`define_eval_config`](mod@define_eval_config) | `evals/define-eval.ts`, `define-eval-config.ts` |
//! | [`abort`], [`control_flow`], [`diagnostics`] | `evals/abort.ts`, `control-flow.ts`, `diagnostics.ts` |
//! | [`session`], [`session_manager`], [`session_cleanup`], [`session_content`] | the matching `evals/session*.ts` |
//! | [`context`], [`judge`], [`target`], [`mock_model`](mod@mock_model) | `evals/context.ts`, `judge.ts`, `target.ts`, `mock-model.ts` |
//! | [`assertions`] | `evals/assertions/{collector,run,scoped}.ts` |
//! | [`expect`] | `evals/expect/{index,levenshtein}.ts` |
//! | [`loaders`] | `evals/loaders/{json,yaml}.ts` |
//! | [`runner`] | `evals/runner/*` including `reporters/*` |
//! | [`cli`] | `evals/cli/{eval,eval-client,filter}.ts` |
//!
//! Two modules have no eve counterpart because eve gets the behaviour from its JS host:
//! [`spawn`] builds and starts an agent binary's `serve` on an ephemeral port (eve calls
//! `createDevelopmentServer` in-process) and [`conformance`] diffs a captured event stream
//! against a recorded eve NDJSON golden for the Phase 5 conformance gate.
//!
//! The public entry point for `adam eval` is [`run`]; eval authors use the
//! `#[adam::eval]` / `adam::eval_config!` macros from `adam-macros`, whose expansions
//! register through [`registry`].

// The matcher, judge, reporter and session-driver types are callback-shaped
// (`Arc<dyn Fn(..) -> ..>`) exactly as eve's are; naming each one would obscure rather than
// clarify. The wire-shaped enums mirror eve's unions verbatim, same rationale as adam-protocol.
#![allow(clippy::type_complexity, clippy::large_enum_variant)]
// The workspace `clippy.toml` forbids wall-clock reads, sleeps and environment reads because
// they make a durable workflow body non-deterministic on replay. None of this crate is a
// workflow body: it is the out-of-process eval driver, which by definition owns the run's
// wall-clock timeouts (`t.sleep`, `--timeout`), its health polling, its report timestamps and
// the credentials the target needs from the environment. Those reads are the behaviour under
// test, not a hazard, so the lint is allowed crate-wide rather than at dozens of call sites.
#![allow(clippy::disallowed_methods)]

// `#[adam::eval]` expands to `::adam_evals::` paths. This alias lets the crate's own tests
// exercise that expansion against itself, so the macro, the registry and the id derivation are
// checked together without a separate fixture package.
#[cfg(test)]
extern crate self as adam_evals;

pub mod abort;
pub mod assertions;
pub mod cli;
pub mod conformance;
pub mod context;
pub mod control_flow;
pub mod define_eval;
pub mod define_eval_config;
pub mod diagnostics;
pub mod expect;
pub mod judge;
pub mod loaders;
pub mod r#match;
pub mod mock_evaluation_model;
pub mod mock_model;
mod pending_inputs;
pub mod registry;
pub mod runner;
pub mod session;
pub mod session_cleanup;
pub mod session_content;
pub mod session_manager;
pub mod spawn;
pub mod target;
pub mod testing;
pub mod types;

// ---------------------------------------------------------------------------
// Eval definition (eve `evals/index.ts`)
// ---------------------------------------------------------------------------

pub use define_eval::define_eval;
pub use define_eval_config::define_eval_config;
pub use mock_model::mock_model;
pub use session::EvalTurnFailedError;

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

pub use adam_client::types::CancelSessionResult;
pub use adam_protocol::input::{InputRequest, InputResponse};
pub use adam_protocol::message::{RuntimeIdentity, RuntimeTraceContext};

pub use r#match::{
    CountMatcher, EventMatch, InputRequestMatchOptions, SkillLoadMatchOptions,
    SubagentCallMatchOptions, ToolCallMatchOptions, ValueMatcher,
};

pub use types::{
    ActionStatus, Assertion, AssertionEvaluation, AssertionHandle, AssertionResult,
    AssertionSeverity, DerivedFacts, Eval, EvalAbort, EvalConfig, EvalConfigInput, EvalDefinition,
    EvalInput, EvalJudgeConfig, EvalOutcome, EvalResult, EvalRunSummary, EvalSessionResult,
    EvalSetupFn, EvalSharedContext, EvalTaskResult, EvalTeardownFn, EvalTraceContext, EvalVerdict,
    JudgeBatch, JudgeInput, JudgeOpts, JudgeQuestion, ScheduleDispatchResult, SubagentCall, Target,
    TargetCapabilities, ToolCall, eval_setup, eval_teardown,
};

pub use assertions::{EvalAssertions, EvalOutputAssertions};
pub use context::EvalContext;
pub use judge::JudgeContext;
pub use registry::{LinkedEvalFile, RegisteredEval, unlinked_registrations};
pub use session::{EvalLiveTurn, EvalSession, EvalTurn};
pub use target::EvalTargetHandle;

pub use mock_model::{
    MockModelCatalog, MockModelMessage, MockModelRequest, MockModelResponse, MockModelTool,
    MockModelToolCall, MockModelToolResult, MockModelUsage,
};

pub use mock_evaluation_model::{
    MockEvaluationQuestionType, MockEvaluationRequest, MockEvaluationResponse,
    mock_evaluation_model,
};

pub use runner::reporters::{
    Braintrust, BraintrustReporterConfig, Console, ConsoleReporterConfig, Datadog,
    DatadogReporterConfig, EvalCompleteContext, EvalReporter, EvalSessionStartEvent,
    EvalStartEvent, JUnit, JUnitReporterConfig,
};
pub use runner::{DeriveRunFactsOptions, RunEvalsOptions, derive_run_facts, run_evals};

// ---------------------------------------------------------------------------
// Library entry point used by `adam eval`
// ---------------------------------------------------------------------------

pub use cli::eval::{RunOptions, RunOutcome, run};

/// Re-exported so `#[adam::eval]`'s expansion can submit its registration without the eval
/// package depending on `inventory` directly.
pub use inventory;
#[cfg(test)]
mod evaluate_eve_ports;
#[cfg(test)]
mod judge_eve_ports;
#[cfg(test)]
mod session_eve_ports;
#[cfg(test)]
mod target_eve_ports;
