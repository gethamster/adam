//! The reporters an eval run drives (`evals/runner/reporters/*`, `evals/reporters/index.ts`).

#![allow(non_snake_case)]

pub mod assertion_diagnostics;
pub mod braintrust;
pub mod console;
pub mod datadog;
pub mod junit;
pub mod types;

pub use assertion_diagnostics::{
    format_assertion_failure_detail_lines, format_assertion_failure_headline,
};
pub use braintrust::{
    Braintrust, BraintrustApi, BraintrustExperiment, BraintrustInitOptions, BraintrustRepoInfo,
    BraintrustReporterConfig,
};
pub use console::{Console, ConsoleReporterConfig, console_to_buffer};
pub use datadog::{
    Datadog, DatadogExperimentsClient, DatadogReporterConfig, DatadogStartExperimentOptions,
};
pub use junit::{JUnit, JUnitReporterConfig, render_junit};
pub use types::{EvalCompleteContext, EvalReporter, EvalSessionStartEvent, EvalStartEvent};
#[cfg(test)]
mod datadog_eve_ports;
#[cfg(test)]
mod eve_ports;
