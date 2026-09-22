//! Assertion recording, the deterministic vocabulary, and scope binding
//! (`evals/assertions/*`).

pub mod collector;
pub mod run;
pub mod scoped;

pub use collector::{AssertionCollector, RunAssertion, SubjectSource};
pub use run::AssertionSubject;
pub use scoped::{EvalAssertions, EvalOutputAssertions, ScopedRecorder};
#[cfg(test)]
mod run_eve_ports;
