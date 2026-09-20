//! Executes one eval end to end and computes its verdict (`evals/runner/execute-eval.ts`).

use std::sync::Arc;

use adam_client::Client;

use crate::runner::derive_run_facts::create_empty_derived_facts;
use crate::runner::execute_task::{ExecuteTaskOptions, execute_task};
use crate::runner::verdict::compute_eval_verdict;
use crate::session::EvalSessionStartedEvent;
use crate::target::EvalTargetHandle;
use crate::types::{Eval, EvalOutcome, EvalResult, EvalTaskResult};

type LogSink = Arc<dyn Fn(String) + Send + Sync>;
type SessionStartSink = Arc<dyn Fn(EvalSessionStartedEvent) + Send + Sync>;

/// Options for executing one eval.
pub struct ExecuteEvalOptions {
    pub evaluation: Eval,
    /// Receives `t.log` lines as the eval runs (used by `--verbose`).
    pub on_log: Option<LogSink>,
    /// Receives the first trace context observed for each session.
    pub on_session_start: Option<SessionStartSink>,
    pub target: EvalTargetHandle,
    /// Overrides the eval's own `timeout_ms` when set (CLI `--timeout`).
    pub timeout_ms: Option<u64>,
    /// Runner-owned start time, shared with reporter lifecycle events.
    pub started_at: Option<String>,
    /// Pre-configured client for communicating with the adam agent.
    pub client: Arc<Client>,
}

/// Runs `test(t)`, collects its assertions, and computes the verdict.
pub async fn execute_eval(options: ExecuteEvalOptions) -> EvalResult {
    let started_at = options
        .started_at
        .unwrap_or_else(crate::runner::now_iso8601);
    let timeout_ms = options.timeout_ms.or(options.evaluation.timeout_ms);
    let id = options.evaluation.id.clone();

    let outcome = execute_task(ExecuteTaskOptions {
        client: options.client,
        evaluation: options.evaluation,
        on_log: options.on_log,
        on_session_start: options.on_session_start,
        target: options.target,
        timeout_ms,
    })
    .await;

    let verdict = compute_eval_verdict(
        outcome.error.as_deref(),
        &outcome.assertions,
        outcome.skip_reason.as_deref(),
    );

    EvalResult {
        id,
        result: outcome.result,
        assertions: outcome.assertions,
        verdict,
        error: outcome.error,
        skip_reason: outcome.skip_reason,
        started_at,
        completed_at: crate::runner::now_iso8601(),
    }
}

/// The result eve synthesizes when the task itself could not run at all.
pub fn failed_task_result() -> EvalTaskResult {
    EvalTaskResult {
        status: EvalOutcome::Failed,
        derived: create_empty_derived_facts(),
        ..EvalTaskResult::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assertions::EvalAssertions;
    use crate::conformance::testing::*;
    use crate::testing::{scripted_client, scripted_turn_transport};
    use crate::types::{
        EvalAbort, EvalDefinition, EvalInput, EvalVerdict, TargetCapabilities, TargetKind,
    };
    use adam_client::transport::ScriptedTransport;
    use futures::future::BoxFuture;

    fn eval_with(
        id: &str,
        test: impl Fn(crate::context::EvalContext) -> BoxFuture<'static, Result<(), EvalAbort>>
        + Send
        + Sync
        + 'static,
    ) -> Eval {
        Eval {
            id: id.to_string(),
            definition: EvalDefinition {
                input: EvalInput::new(Arc::new(test)),
            },
        }
    }

    async fn run(transport: Arc<ScriptedTransport>, evaluation: Eval) -> EvalResult {
        let client = Arc::new(scripted_client(transport));
        let target = crate::target::create_eval_target_handle(
            Arc::clone(&client),
            TargetKind::Local,
            "http://eval.test",
            TargetCapabilities::default(),
        );
        execute_eval(ExecuteEvalOptions {
            evaluation,
            on_log: None,
            on_session_start: None,
            target,
            timeout_ms: None,
            started_at: None,
            client,
        })
        .await
    }

    fn happy_turn() -> Arc<ScriptedTransport> {
        scripted_turn_transport(
            "session-1",
            vec![
                turn_started(0),
                message_completed("hello"),
                turn_completed(0),
                session_waiting(),
            ],
        )
    }

    #[tokio::test]
    async fn a_passing_eval_carries_its_id_and_timestamps() {
        let result = run(
            happy_turn(),
            eval_with("weather", |t| {
                Box::pin(async move {
                    t.send_text("hi").await?;
                    t.message_includes("hello");
                    Ok(())
                })
            }),
        )
        .await;
        assert_eq!(result.id, "weather");
        assert_eq!(result.verdict, EvalVerdict::Passed);
        assert!(!result.started_at.is_empty());
        assert!(!result.completed_at.is_empty());
    }

    #[tokio::test]
    async fn a_failing_gate_fails_the_eval() {
        let result = run(
            happy_turn(),
            eval_with("weather", |t| {
                Box::pin(async move {
                    t.send_text("hi").await?;
                    t.message_includes("missing");
                    Ok(())
                })
            }),
        )
        .await;
        assert_eq!(result.verdict, EvalVerdict::Failed);
        assert!(result.error.is_none(), "a failed gate is not an error");
    }

    #[tokio::test]
    async fn a_skipped_eval_reports_its_reason() {
        let result = run(
            Arc::new(ScriptedTransport::empty()),
            eval_with("weather", |t| Box::pin(async move { Err(t.skip("nope")) })),
        )
        .await;
        assert_eq!(result.verdict, EvalVerdict::Skipped);
        assert_eq!(result.skip_reason.as_deref(), Some("nope"));
    }

    #[tokio::test]
    async fn a_soft_threshold_miss_scores_the_eval() {
        let result = run(
            happy_turn(),
            eval_with("weather", |t| {
                Box::pin(async move {
                    t.send_text("hi").await?;
                    t.check(
                        serde_json::json!("hello"),
                        crate::expect::similarity("goodbye"),
                    )
                    .at_least(0.9);
                    Ok(())
                })
            }),
        )
        .await;
        assert_eq!(result.verdict, EvalVerdict::Scored);
    }

    #[test]
    fn the_synthesized_failure_result_is_empty_and_failed() {
        let result = failed_task_result();
        assert_eq!(result.status, EvalOutcome::Failed);
        assert!(result.events.is_empty());
        assert_eq!(result.derived.tool_call_count, 0);
    }
}
