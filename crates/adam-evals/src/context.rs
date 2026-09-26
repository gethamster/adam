//! Builds the `t` handed to an eval's `test(t)` (`evals/context.ts`).

use std::sync::Arc;
use std::time::Duration;

use adam_client::types::{CreateSessionOptions, SendTurnOptions};
use adam_protocol::JsonValue;
use adam_protocol::user_content::UserContent;

use crate::abort::EvalSignal;
use crate::assertions::collector::AssertionCollector;
use crate::assertions::{EvalAssertions, ScopedRecorder};
use crate::control_flow::{eval_requirement_failed, eval_skipped};
use crate::judge::{JudgeContext, JudgeDeps, build_judge_context};
use crate::session::{EvalSession, EvalTurn};
use crate::session_manager::EvalSessionManager;
use crate::target::EvalTargetHandle;
use crate::types::{
    Assertion, AssertionHandle, AssertionSeverity, EvalAbort, EvalJudgeConfig, EvalSharedContext,
};

type LogSink = Arc<dyn Fn(String) + Send + Sync>;

/// The context passed to `test(t)` (`EveEvalContext`).
///
/// Creates independent sessions and carries run-level assertions, value-level assertions and
/// model-backed judges. Scoped assertions (`succeeded`, `called_tool`, …) record an entry
/// evaluated after the test body; `check`, `require` and `judge` evaluate explicit values.
#[derive(Clone)]
pub struct EvalContext {
    manager: EvalSessionManager,
    collector: Arc<AssertionCollector>,
    target: EvalTargetHandle,
    signal: EvalSignal,
    log: LogSink,
    /// LLM-as-judge assertions, bound to the resolved judge model.
    pub judge: JudgeContext,
    /// The run-wide config's `setup` return value, when one was authored (`t.context`).
    shared_context: Option<EvalSharedContext>,
}

impl std::fmt::Debug for EvalContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EvalContext")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

/// Construction input for [`create_eval_context`].
pub struct EvalContextDeps {
    pub manager: EvalSessionManager,
    pub collector: Arc<AssertionCollector>,
    pub target: EvalTargetHandle,
    pub signal: EvalSignal,
    pub judge: Option<EvalJudgeConfig>,
    pub log: LogSink,
    /// The run-wide config's `setup` return value, when one was authored.
    pub shared_context: Option<EvalSharedContext>,
}

/// Wires the session manager (driving), the assertion collector (recording) and the judge
/// namespace into one [`EvalContext`].
pub fn create_eval_context(deps: EvalContextDeps) -> EvalContext {
    let judge_manager = deps.manager.clone();
    let input_manager = deps.manager.clone();
    let judge = build_judge_context(JudgeDeps {
        collector: Arc::clone(&deps.collector),
        get_reply: Arc::new(move || {
            judge_manager
                .last_turn_session()
                .and_then(|session| session.last_turn_message())
        }),
        get_input: Arc::new(move || {
            input_manager
                .last_turn_session()
                .map(|session| session.last_input())
                .unwrap_or_default()
        }),
        judge: deps.judge,
        signal: deps.signal.clone(),
    });

    EvalContext {
        manager: deps.manager,
        collector: deps.collector,
        target: deps.target,
        signal: deps.signal,
        log: deps.log,
        judge,
        shared_context: deps.shared_context,
    }
}

impl EvalContext {
    /// Eval timeout signal.
    pub fn signal(&self) -> &EvalSignal {
        &self.signal
    }

    /// Current target under test.
    pub fn target(&self) -> &EvalTargetHandle {
        &self.target
    }

    /// Structured eval log hook.
    pub fn log(&self, message: impl Into<String>) {
        (self.log)(message.into());
    }

    /// The run-wide config's `setup` return value, downcast to `T`; `None` when no `setup` was
    /// authored or it returned a different type (eve's untyped `t.context`, made typed here).
    pub fn context<T: 'static>(&self) -> Option<&T> {
        self.shared_context.as_deref()?.downcast_ref::<T>()
    }

    /// Pause the eval task, defaulting to 1 second, while respecting the eval timeout signal.
    pub async fn sleep(&self, ms: Option<u64>) -> Result<(), EvalAbort> {
        let duration = Duration::from_millis(ms.unwrap_or(1_000));
        if self.signal.aborted() {
            return Err(EvalAbort::failed("The eval timed out."));
        }
        tokio::select! {
            biased;
            () = self.signal.aborted_future() => Err(EvalAbort::failed("The eval timed out.")),
            () = tokio::time::sleep(duration) => Ok(()),
        }
    }

    /// Create a new session without starting a turn or reading events.
    pub async fn session(&self, options: CreateSessionOptions) -> Result<EvalSession, EvalAbort> {
        self.manager.session(options).await
    }

    /// Create a new session with its first message and wait for the turn to settle.
    pub async fn send(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<EvalTurn, EvalAbort> {
        self.manager.send(message, options).await
    }

    /// `t.send` with plain text.
    pub async fn send_text(&self, message: &str) -> Result<EvalTurn, EvalAbort> {
        self.send(
            UserContent::Text(message.to_string()),
            SendTurnOptions::default(),
        )
        .await
    }

    /// Apply a value-level assertion (from [`crate::expect`]) to a value.
    pub fn check(&self, value: JsonValue, assertion: Assertion) -> AssertionHandle {
        let severity = assertion.severity;
        let threshold = assertion.threshold;
        let name = assertion.name.clone();
        self.collector.record_value(
            name,
            severity,
            threshold,
            Box::pin(async move { Ok(assertion.evaluate(value).await) }),
        )
    }

    /// Record an immediate gate and abort dependent control flow when it fails.
    pub async fn require(
        &self,
        value: JsonValue,
        assertion: Assertion,
    ) -> Result<JsonValue, EvalAbort> {
        let gated = assertion.gate(assertion.threshold);
        let name = gated.name.clone();
        let threshold = gated.threshold;
        let subject = value.clone();
        let passed = self
            .collector
            .record_requirement(
                name,
                threshold,
                Box::pin(async move { Ok(gated.evaluate(subject).await) }),
            )
            .await;
        if !passed {
            return Err(eval_requirement_failed());
        }
        Ok(value)
    }

    /// Mark this eval as intentionally skipped and stop executing its test body.
    ///
    /// eve's `skip` never returns; in Rust it produces the abort the body returns with `?`.
    pub fn skip(&self, reason: &str) -> EvalAbort {
        if reason.trim().is_empty() {
            return EvalAbort::failed("skip() requires a non-empty reason.");
        }
        if self.collector.has_entries() || self.manager.has_activity() {
            return EvalAbort::failed(
                "skip() must be called before creating sessions, sending messages, or recording assertions.",
            );
        }
        eval_skipped(reason)
    }

    /// The assertion collector, exposed for the runner.
    pub fn collector(&self) -> &Arc<AssertionCollector> {
        &self.collector
    }

    /// Records a soft value assertion without the `check` name defaulting.
    pub fn check_with(
        &self,
        value: JsonValue,
        assertion: Assertion,
        severity: AssertionSeverity,
    ) -> AssertionHandle {
        let handle = self.check(value, assertion);
        match severity {
            AssertionSeverity::Gate => handle.gate(None),
            AssertionSeverity::Soft => handle.soft(None),
        };
        handle
    }
}

impl EvalAssertions for EvalContext {
    fn assertion_recorder(&self) -> ScopedRecorder {
        ScopedRecorder::final_scope(Arc::clone(&self.collector))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expect::includes;
    use crate::session_manager::EvalSessionManagerInput;
    use crate::target::create_eval_target_handle;
    use crate::testing::scripted_client;
    use crate::types::{EvalTaskResult, TargetCapabilities, TargetKind};
    use adam_client::transport::ScriptedTransport;

    fn context() -> (EvalContext, Arc<AssertionCollector>) {
        let client = Arc::new(scripted_client(Arc::new(ScriptedTransport::empty())));
        let collector = AssertionCollector::new();
        let manager = EvalSessionManager::new(EvalSessionManagerInput {
            client: Arc::clone(&client),
            collector: Some(Arc::clone(&collector)),
            on_session_start: None,
            signal: EvalSignal::never(),
        });
        let target = create_eval_target_handle(
            client,
            TargetKind::Local,
            "http://eval.test",
            TargetCapabilities { dev_routes: true },
        );
        let context = create_eval_context(EvalContextDeps {
            manager,
            collector: Arc::clone(&collector),
            target,
            signal: EvalSignal::never(),
            judge: None,
            log: Arc::new(|_| {}),
            shared_context: None,
        });
        (context, collector)
    }

    #[tokio::test]
    async fn check_records_a_value_assertion() {
        let (context, collector) = context();
        context.check(JsonValue::String("Paris".into()), includes("Par"));
        let results = collector.finalize(&EvalTaskResult::default()).await;
        assert_eq!(results[0].name, "includes(Par)");
        assert!(results[0].passed);
    }

    #[tokio::test]
    async fn require_aborts_when_the_gate_fails() {
        let (context, collector) = context();
        let error = context
            .require(JsonValue::String("Berlin".into()), includes("Paris"))
            .await
            .unwrap_err();
        assert!(matches!(error, EvalAbort::RequirementFailed));
        let results = collector.finalize(&EvalTaskResult::default()).await;
        assert!(!results[0].passed);
    }

    #[tokio::test]
    async fn require_returns_the_value_when_the_gate_holds() {
        let (context, _) = context();
        let value = context
            .require(JsonValue::String("Paris".into()), includes("Par"))
            .await
            .unwrap();
        assert_eq!(value, JsonValue::String("Paris".into()));
    }

    #[test]
    fn skip_requires_a_non_empty_reason() {
        let (context, _) = context();
        assert_eq!(
            context.skip("  ").to_string(),
            "skip() requires a non-empty reason."
        );
    }

    #[test]
    fn skip_must_come_before_any_activity() {
        let (context, _) = context();
        context.succeeded();
        assert_eq!(
            context.skip("no credentials").to_string(),
            "skip() must be called before creating sessions, sending messages, or recording assertions."
        );
    }

    #[test]
    fn skip_produces_the_skipped_abort() {
        let (context, _) = context();
        assert!(
            matches!(context.skip("no credentials"), EvalAbort::Skipped(reason) if reason == "no credentials")
        );
    }

    #[tokio::test]
    async fn sleep_respects_an_already_aborted_signal() {
        let (mut context, _) = context();
        let signal = EvalSignal::new();
        signal.abort();
        context.signal = signal;
        assert!(context.sleep(Some(10_000)).await.is_err());
    }

    #[tokio::test]
    async fn run_level_assertions_evaluate_against_the_final_result() {
        let (context, collector) = context();
        context.succeeded();
        let result = EvalTaskResult {
            status: crate::types::EvalOutcome::Failed,
            ..EvalTaskResult::default()
        };
        let results = collector.finalize(&result).await;
        assert!(!results[0].passed);
        assert_eq!(results[0].message.as_deref(), Some("run failed"));
    }

    #[test]
    fn the_log_hook_receives_every_line() {
        let client = Arc::new(scripted_client(Arc::new(ScriptedTransport::empty())));
        let collector = AssertionCollector::new();
        let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        let context = create_eval_context(EvalContextDeps {
            manager: EvalSessionManager::new(EvalSessionManagerInput {
                client: Arc::clone(&client),
                collector: Some(Arc::clone(&collector)),
                on_session_start: None,
                signal: EvalSignal::never(),
            }),
            collector,
            target: create_eval_target_handle(
                client,
                TargetKind::Local,
                "http://eval.test",
                TargetCapabilities::default(),
            ),
            signal: EvalSignal::never(),
            judge: None,
            log: Arc::new(move |line| sink.lock().unwrap().push(line)),
            shared_context: None,
        });
        context.log("hello");
        assert_eq!(lines.lock().unwrap().as_slice(), ["hello".to_string()]);
    }

    #[test]
    fn context_downcasts_the_shared_setup_value() {
        struct Database(u32);
        let (mut context, _) = context();
        context.shared_context = Some(Arc::new(Database(7)));
        assert_eq!(context.context::<Database>().unwrap().0, 7);
        assert!(context.context::<String>().is_none());
    }

    #[test]
    fn context_is_none_without_a_setup_callback() {
        let (context, _) = context();
        assert!(context.context::<String>().is_none());
    }
}
