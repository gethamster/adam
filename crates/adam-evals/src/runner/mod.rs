//! Discovery, execution, artifacts and reporting for one eval run (`evals/runner/*`).

pub mod artifacts;
pub mod derive_run_facts;
pub mod discover;
pub mod execute_eval;
pub mod execute_task;
#[cfg(test)]
mod execute_task_eve_ports;
#[cfg(test)]
mod execute_task_scripted_eve_ports;
pub mod reporters;
pub mod resolve_git_metadata;
pub mod run_evals;
#[cfg(test)]
mod run_evals_eve_ports;
pub mod verdict;

pub use derive_run_facts::{DeriveRunFactsOptions, create_empty_derived_facts, derive_run_facts};
pub use discover::{EvalDiscovery, discover_eval_files, matches_eval_filter};
pub use execute_eval::{ExecuteEvalOptions, execute_eval};
pub use execute_task::{ExecuteTaskOptions, ExecuteTaskResult, execute_task};
pub use run_evals::{RunEvalsOptions, run_evals};
pub use verdict::compute_eval_verdict;

/// The ISO-8601 timestamp format every runner timestamp uses (`new Date().toISOString()`).
///
/// Wall-clock reads are confined to this one function so a caller that needs a deterministic
/// clock has a single seam; the runner is not a durable workflow body, so the ambient clock is
/// the right source here.
pub fn now_iso8601() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_are_iso8601_with_millis() {
        let stamp = now_iso8601();
        assert!(stamp.ends_with('Z'), "{stamp}");
        assert!(
            chrono::DateTime::parse_from_rfc3339(&stamp).is_ok(),
            "{stamp}"
        );
        assert_eq!(stamp.len(), 24, "{stamp}");
    }
}
