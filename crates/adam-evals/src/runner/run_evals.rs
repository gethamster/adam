//! Executes a set of evals as one run (`evals/runner/run-evals.ts`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use adam_client::Client;
use futures::stream::{FuturesUnordered, StreamExt};

use crate::runner::artifacts::{resolve_artifact_directory, write_artifacts};
use crate::runner::execute_eval::{ExecuteEvalOptions, execute_eval};
use crate::runner::reporters::types::{
    EvalCompleteContext, EvalReporter, EvalSessionStartEvent, EvalStartEvent,
};
use crate::target::EvalTargetHandle;
use crate::types::{
    Eval, EvalConfig, EvalResult, EvalRunSummary, EvalSharedContext, EvalVerdict, Target,
};

const DEFAULT_MAX_CONCURRENCY: usize = 8;

type EvalLogSink = Arc<dyn Fn(&str, &str) + Send + Sync>;

/// Options for executing a set of evals as one run.
pub struct RunEvalsOptions {
    pub evaluations: Vec<Eval>,
    /// Run-wide configuration from `evals/evals.config.rs`.
    pub config: EvalConfig,
    pub target: EvalTargetHandle,
    pub client: Arc<Client>,
    pub app_root: PathBuf,
    /// Run-level reporters (console, JUnit) that observe every eval.
    pub reporters: Vec<Arc<dyn EvalReporter>>,
    /// When false, eval-defined and config `reporters` are ignored (CLI `--skip-report`).
    pub include_eval_reporters: bool,
    /// Maximum number of evals executing at once; defaults to 8.
    pub max_concurrency: Option<usize>,
    /// Overrides every eval's `timeout_ms` when set (CLI `--timeout`).
    pub timeout_ms: Option<u64>,
    /// Receives verbose activity lines as evals run.
    pub on_eval_log: Option<EvalLogSink>,
    /// When false, the run writes no `.adam/evals/` artifacts (used by in-process tests).
    pub write_artifacts: bool,
    /// The run-wide config's `setup` return value, shared with every eval's `t.context::<T>()`.
    pub shared_context: Option<EvalSharedContext>,
}

impl RunEvalsOptions {
    pub fn new(
        evaluations: Vec<Eval>,
        config: EvalConfig,
        target: EvalTargetHandle,
        client: Arc<Client>,
        app_root: impl Into<PathBuf>,
    ) -> Self {
        Self {
            evaluations,
            config,
            target,
            client,
            app_root: app_root.into(),
            reporters: Vec::new(),
            include_eval_reporters: true,
            max_concurrency: None,
            timeout_ms: None,
            on_eval_log: None,
            write_artifacts: true,
            shared_context: None,
        }
    }
}

/// One reporter bound to the subset of evals that should observe it.
struct ReporterBinding {
    reporter: Arc<dyn EvalReporter>,
    eval_ids: Vec<String>,
}

impl ReporterBinding {
    fn observes(&self, id: &str) -> bool {
        self.eval_ids.iter().any(|entry| entry == id)
    }
}

/// Executes every eval with bounded concurrency, drives reporters, writes run artifacts under
/// `.adam/evals/`, and returns the aggregated summary.
///
/// Run-level reporters observe every eval. Eval-defined reporters observe only the evals that
/// reference them; a reporter instance shared by several evals is deduplicated (by `Arc`
/// identity, matching eve's `Set<EvalReporter>` of instances) and observes all of them as one
/// group.
pub async fn run_evals(options: RunEvalsOptions) -> Result<EvalRunSummary, String> {
    let max_concurrency = options
        .max_concurrency
        .or(options.config.max_concurrency)
        .unwrap_or(DEFAULT_MAX_CONCURRENCY);
    // A zero pool size would make the scheduling loop spin without ever starting a task.
    if max_concurrency == 0 {
        return Err("Eval max_concurrency must be a positive integer; got 0.".to_string());
    }

    let evaluations: Vec<Eval> = options
        .evaluations
        .iter()
        .map(|evaluation| apply_config_defaults(evaluation, &options.config))
        .collect();
    let started_at = crate::runner::now_iso8601();
    let target = options.target.target().clone();
    let bindings = build_reporter_bindings(&options, &evaluations);

    for binding in &bindings {
        let observed: Vec<Eval> = evaluations
            .iter()
            .filter(|evaluation| binding.observes(&evaluation.id))
            .cloned()
            .collect();
        binding.reporter.on_run_start(&observed, &target).await?;
    }

    // Reporter callbacks run on a serial queue off the hot path so a slow reporter never
    // throttles the pool; the queue drains before the run completes.
    let (reporter_tx, mut reporter_rx) = tokio::sync::mpsc::unbounded_channel::<ReporterCallback>();
    let queue_bindings: Vec<(Arc<dyn EvalReporter>, Vec<String>)> = bindings
        .iter()
        .map(|binding| (Arc::clone(&binding.reporter), binding.eval_ids.clone()))
        .collect();
    let reporter_queue = tokio::spawn(async move {
        let mut errors: Vec<String> = Vec::new();
        while let Some(callback) = reporter_rx.recv().await {
            for (reporter, eval_ids) in &queue_bindings {
                if !eval_ids.iter().any(|entry| entry == &callback.eval_id) {
                    continue;
                }
                let outcome = match &callback.kind {
                    ReporterCallbackKind::Start(event) => reporter.on_eval_start(event).await,
                    ReporterCallbackKind::SessionStart(event) => {
                        reporter.on_session_start(event).await
                    }
                    ReporterCallbackKind::Complete(result, context) => {
                        reporter.on_eval_complete(result, Some(context)).await
                    }
                };
                if let Err(error) = outcome {
                    errors.push(error);
                }
            }
        }
        errors
    });

    let mut pending = evaluations.clone().into_iter();
    let mut executing = FuturesUnordered::new();
    let mut results: Vec<EvalResult> = Vec::new();
    let shared_context = options.shared_context.clone();

    loop {
        while executing.len() < max_concurrency
            && let Some(evaluation) = pending.next()
        {
            let eval_started_at = crate::runner::now_iso8601();
            let _ = reporter_tx.send(ReporterCallback {
                eval_id: evaluation.id.clone(),
                kind: ReporterCallbackKind::Start(EvalStartEvent {
                    evaluation: evaluation.clone(),
                    started_at: eval_started_at.clone(),
                    target: target.clone(),
                }),
            });

            let client = Arc::clone(&options.client);
            let handle = options.target.clone();
            let timeout_ms = options.timeout_ms;
            let on_eval_log = options.on_eval_log.clone();
            let tx = reporter_tx.clone();
            // A live observer may outlast its eval body. It can report while the run
            // owns the queue, but must not keep the queue's final drain open itself.
            let session_tx = reporter_tx.downgrade();
            let session_target = target.clone();
            let session_evaluation = evaluation.clone();
            let log_id = evaluation.id.clone();
            let complete_target = target.clone();
            let eval_shared_context = shared_context.clone();

            executing.push(async move {
                let result = execute_eval(ExecuteEvalOptions {
                    evaluation: evaluation.clone(),
                    on_log: on_eval_log.clone().map(|sink| {
                        let id = log_id.clone();
                        Arc::new(move |message: String| sink(&id, &message))
                            as Arc<dyn Fn(String) + Send + Sync>
                    }),
                    shared_context: eval_shared_context,
                    on_session_start: Some(Arc::new(move |event| {
                        let Some(session_tx) = session_tx.upgrade() else {
                            return;
                        };
                        let _ = session_tx.send(ReporterCallback {
                            eval_id: session_evaluation.id.clone(),
                            kind: ReporterCallbackKind::SessionStart(EvalSessionStartEvent {
                                evaluation: session_evaluation.clone(),
                                started_at: event.started_at.clone(),
                                target: session_target.clone(),
                                primary: event.primary,
                                session_id: event.session_id.clone(),
                                trace_context: event.trace_context.clone(),
                            }),
                        });
                    })),
                    target: handle,
                    timeout_ms,
                    started_at: Some(eval_started_at),
                    client,
                })
                .await;

                if let Some(sink) = &on_eval_log {
                    for session in &result.result.sessions {
                        let Some(session_id) = &session.session_id else {
                            continue;
                        };
                        let role = if session.primary {
                            "primary session"
                        } else {
                            "secondary session"
                        };
                        sink(
                            &evaluation.id,
                            &format!("workflow run id ({role}): {session_id}"),
                        );
                    }
                }

                let _ = tx.send(ReporterCallback {
                    eval_id: evaluation.id.clone(),
                    kind: ReporterCallbackKind::Complete(
                        Box::new(result.clone()),
                        Box::new(EvalCompleteContext {
                            evaluation: evaluation.clone(),
                            target: complete_target,
                            trace_contexts: result.result.trace_contexts.clone(),
                        }),
                    ),
                });
                result
            });
        }

        match executing.next().await {
            Some(result) => results.push(result),
            None => break,
        }
    }

    drop(reporter_tx);
    let reporter_errors = reporter_queue.await.map_err(|error| error.to_string())?;
    if let Some(error) = reporter_errors.into_iter().next() {
        return Err(error);
    }

    // Report results in discovery order regardless of completion order.
    let order: BTreeMap<&str, usize> = evaluations
        .iter()
        .enumerate()
        .map(|(index, evaluation)| (evaluation.id.as_str(), index))
        .collect();
    results.sort_by_key(|result| order.get(result.id.as_str()).copied().unwrap_or(0));

    let summary = build_summary(target.clone(), results, started_at);

    if options.write_artifacts {
        let artifact_dir = resolve_artifact_directory(&options.app_root, chrono::Utc::now());
        write_artifacts(&artifact_dir, &summary)
            .await
            .map_err(|error| error.to_string())?;
    }

    for binding in &bindings {
        binding
            .reporter
            .on_run_complete(&scope_summary(&summary, &binding.eval_ids))
            .await?;
    }

    Ok(summary)
}

struct ReporterCallback {
    eval_id: String,
    kind: ReporterCallbackKind,
}

enum ReporterCallbackKind {
    Start(EvalStartEvent),
    SessionStart(EvalSessionStartEvent),
    Complete(Box<EvalResult>, Box<EvalCompleteContext>),
}

fn build_reporter_bindings(
    options: &RunEvalsOptions,
    evaluations: &[Eval],
) -> Vec<ReporterBinding> {
    let all_ids: Vec<String> = evaluations
        .iter()
        .map(|evaluation| evaluation.id.clone())
        .collect();

    // Run-level reporters (CLI console/JUnit and config reporters) each observe every eval. A
    // reporter instance is bound at most once, so referencing a config reporter from an eval
    // too does not double-fire its callbacks.
    let mut run_level: Vec<Arc<dyn EvalReporter>> = Vec::new();
    for reporter in &options.reporters {
        push_unique(&mut run_level, reporter);
    }
    if options.include_eval_reporters {
        for reporter in &options.config.reporters {
            push_unique(&mut run_level, reporter);
        }
    }

    let mut bindings: Vec<ReporterBinding> = run_level
        .iter()
        .map(|reporter| ReporterBinding {
            reporter: Arc::clone(reporter),
            eval_ids: all_ids.clone(),
        })
        .collect();

    if !options.include_eval_reporters {
        return bindings;
    }

    let mut scoped: Vec<(Arc<dyn EvalReporter>, Vec<String>)> = Vec::new();
    for evaluation in evaluations {
        for reporter in &evaluation.reporters {
            if contains_reporter(&run_level, reporter) {
                continue;
            }
            match scoped
                .iter_mut()
                .find(|(existing, _)| same_reporter(existing, reporter))
            {
                Some((_, ids)) => {
                    if !ids.contains(&evaluation.id) {
                        ids.push(evaluation.id.clone());
                    }
                }
                None => scoped.push((Arc::clone(reporter), vec![evaluation.id.clone()])),
            }
        }
    }
    bindings.extend(
        scoped
            .into_iter()
            .map(|(reporter, eval_ids)| ReporterBinding { reporter, eval_ids }),
    );
    bindings
}

fn same_reporter(left: &Arc<dyn EvalReporter>, right: &Arc<dyn EvalReporter>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(left), Arc::as_ptr(right))
}

fn contains_reporter(list: &[Arc<dyn EvalReporter>], reporter: &Arc<dyn EvalReporter>) -> bool {
    list.iter().any(|entry| same_reporter(entry, reporter))
}

fn push_unique(list: &mut Vec<Arc<dyn EvalReporter>>, reporter: &Arc<dyn EvalReporter>) {
    if !contains_reporter(list, reporter) {
        list.push(Arc::clone(reporter));
    }
}

/// Fills per-eval defaults from the run config without replacing authored values.
fn apply_config_defaults(evaluation: &Eval, config: &EvalConfig) -> Eval {
    let judge = evaluation.judge.clone().or_else(|| config.judge.clone());
    let timeout_ms = evaluation.timeout_ms.or(config.timeout_ms);
    if judge.is_none() == evaluation.judge.is_none() && timeout_ms == evaluation.timeout_ms {
        return evaluation.clone();
    }
    let mut updated = evaluation.clone();
    updated.definition.input.judge = judge;
    updated.definition.input.timeout_ms = timeout_ms;
    updated
}

fn build_summary(target: Target, results: Vec<EvalResult>, started_at: String) -> EvalRunSummary {
    EvalRunSummary {
        passed: count_verdicts(&results, EvalVerdict::Passed),
        failed: count_verdicts(&results, EvalVerdict::Failed),
        scored: count_verdicts(&results, EvalVerdict::Scored),
        skipped: count_verdicts(&results, EvalVerdict::Skipped),
        errored: results
            .iter()
            .filter(|result| result.error.is_some())
            .count(),
        target,
        results,
        started_at,
        completed_at: crate::runner::now_iso8601(),
    }
}

/// Narrows a run summary to the subset of results a scoped reporter observes.
fn scope_summary(summary: &EvalRunSummary, eval_ids: &[String]) -> EvalRunSummary {
    if summary
        .results
        .iter()
        .all(|result| eval_ids.contains(&result.id))
    {
        return summary.clone();
    }
    let results: Vec<EvalResult> = summary
        .results
        .iter()
        .filter(|result| eval_ids.contains(&result.id))
        .cloned()
        .collect();
    EvalRunSummary {
        passed: count_verdicts(&results, EvalVerdict::Passed),
        failed: count_verdicts(&results, EvalVerdict::Failed),
        scored: count_verdicts(&results, EvalVerdict::Scored),
        skipped: count_verdicts(&results, EvalVerdict::Skipped),
        errored: results
            .iter()
            .filter(|result| result.error.is_some())
            .count(),
        results,
        ..summary.clone()
    }
}

fn count_verdicts(results: &[EvalResult], verdict: EvalVerdict) -> usize {
    results
        .iter()
        .filter(|result| result.verdict == verdict)
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assertions::EvalAssertions;
    use crate::conformance::testing::*;
    use crate::runner::reporters::types::EvalCompleteContext;
    use crate::testing::scripted_client;
    use crate::types::{EvalAbort, EvalDefinition, EvalInput, TargetCapabilities, TargetKind};
    use adam_client::transport::ScriptedTransport;
    use async_trait::async_trait;
    use futures::future::BoxFuture;
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingReporter {
        events: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl EvalReporter for RecordingReporter {
        async fn on_run_start(&self, evaluations: &[Eval], _target: &Target) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("start:{}", evaluations.len()));
            Ok(())
        }
        async fn on_eval_start(&self, event: &EvalStartEvent) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("eval-start:{}", event.evaluation.id));
            Ok(())
        }
        async fn on_session_start(&self, event: &EvalSessionStartEvent) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("session-start:{}", event.session_id));
            Ok(())
        }
        async fn on_eval_complete(
            &self,
            result: &EvalResult,
            _context: Option<&EvalCompleteContext>,
        ) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("eval-complete:{}", result.id));
            Ok(())
        }
        async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("complete:{}", summary.results.len()));
            Ok(())
        }
    }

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

    fn passing(id: &str) -> Eval {
        eval_with(id, |t| {
            Box::pin(async move {
                t.send_text("hi").await?;
                t.message_includes("hello");
                Ok(())
            })
        })
    }

    fn options(evaluations: Vec<Eval>) -> RunEvalsOptions {
        let transport = Arc::new(ScriptedTransport::with_handler(|request| {
            if request.url.contains("/stream") {
                crate::testing::stream_response_for(
                    &[
                        turn_started(0),
                        message_completed("hello"),
                        turn_completed(0),
                        session_waiting(),
                    ],
                    crate::testing::SCRIPTED_DELIVERY_ID,
                )
            } else {
                crate::testing::accepted_response("session-1", crate::testing::SCRIPTED_DELIVERY_ID)
            }
        }));
        let client = Arc::new(scripted_client(transport));
        let target = crate::target::create_eval_target_handle(
            Arc::clone(&client),
            TargetKind::Local,
            "http://eval.test",
            TargetCapabilities::default(),
        );
        let mut options = RunEvalsOptions::new(
            evaluations,
            crate::define_eval_config(Default::default()).unwrap(),
            target,
            client,
            std::env::temp_dir(),
        );
        options.write_artifacts = false;
        options
    }

    #[tokio::test]
    async fn runs_every_eval_and_reports_in_discovery_order() {
        let reporter = Arc::new(RecordingReporter::default());
        let mut options = options(vec![passing("b"), passing("a")]);
        options.reporters = vec![Arc::clone(&reporter) as Arc<dyn EvalReporter>];
        options.max_concurrency = Some(1);

        let summary = run_evals(options).await.unwrap();
        assert_eq!(summary.passed, 2);
        assert_eq!(summary.failed, 0);
        assert_eq!(
            summary
                .results
                .iter()
                .map(|result| result.id.as_str())
                .collect::<Vec<_>>(),
            ["b", "a"],
            "results keep discovery order"
        );

        let events = reporter.events.lock().unwrap().clone();
        assert_eq!(events.first().unwrap(), "start:2");
        assert_eq!(events.last().unwrap(), "complete:2");
        assert!(events.contains(&"eval-complete:a".to_string()));
    }

    #[tokio::test]
    async fn a_zero_concurrency_is_rejected() {
        let mut options = options(vec![passing("a")]);
        options.max_concurrency = Some(0);
        assert!(
            run_evals(options)
                .await
                .unwrap_err()
                .starts_with("Eval max_concurrency must be a positive integer")
        );
    }

    #[tokio::test]
    async fn an_eval_reporter_observes_only_its_own_eval() {
        let reporter = Arc::new(RecordingReporter::default());
        let shared: Arc<dyn EvalReporter> = Arc::clone(&reporter) as Arc<dyn EvalReporter>;
        let mut first = passing("a");
        first.definition.input.reporters = vec![shared];
        let options = options(vec![first, passing("b")]);
        run_evals(options).await.unwrap();

        // The scoped reporter saw one eval start and a summary narrowed to it.
        let events = reporter.events.lock().unwrap().clone();
        assert_eq!(events.first().unwrap(), "start:1");
        assert_eq!(events.last().unwrap(), "complete:1");
        assert!(!events.contains(&"eval-complete:b".to_string()));
    }

    #[tokio::test]
    async fn a_reporter_shared_by_two_evals_is_bound_once() {
        let reporter = Arc::new(RecordingReporter::default());
        let shared: Arc<dyn EvalReporter> = Arc::clone(&reporter) as Arc<dyn EvalReporter>;
        let mut first = passing("a");
        first.definition.input.reporters = vec![Arc::clone(&shared)];
        let mut second = passing("b");
        second.definition.input.reporters = vec![shared];
        run_evals(options(vec![first, second])).await.unwrap();

        let events = reporter.events.lock().unwrap().clone();
        assert_eq!(events.first().unwrap(), "start:2");
        assert_eq!(
            events.iter().filter(|e| e.starts_with("complete:")).count(),
            1,
            "one binding means one run-complete callback"
        );
    }

    #[tokio::test]
    async fn skip_report_ignores_eval_defined_reporters() {
        let scoped = Arc::new(RecordingReporter::default());
        let mut first = passing("a");
        first.definition.input.reporters = vec![Arc::clone(&scoped) as Arc<dyn EvalReporter>];
        let mut options = options(vec![first]);
        options.include_eval_reporters = false;
        run_evals(options).await.unwrap();
        assert!(scoped.events.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_config_timeout_is_a_default_the_eval_overrides() {
        let mut evaluation = passing("a");
        evaluation.definition.input.timeout_ms = Some(1_000);
        let config = crate::define_eval_config(crate::types::EvalConfigInput {
            timeout_ms: Some(5_000),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            apply_config_defaults(&evaluation, &config).timeout_ms,
            Some(1_000)
        );
        let without = passing("b");
        assert_eq!(
            apply_config_defaults(&without, &config).timeout_ms,
            Some(5_000)
        );
    }

    #[tokio::test]
    async fn an_empty_run_summarizes_nothing() {
        let summary = run_evals(options(Vec::new())).await.unwrap();
        assert_eq!(summary.results.len(), 0);
        assert_eq!(summary.passed, 0);
    }

    #[tokio::test]
    async fn a_failed_eval_still_delivers_its_completion_before_the_run_report() {
        let reporter = Arc::new(RecordingReporter::default());
        let failed = eval_with("failed", |_t| {
            Box::pin(async { Err(EvalAbort::failed("expected fixture failure")) })
        });
        let mut options = options(vec![failed]);
        options.reporters = vec![Arc::clone(&reporter) as Arc<dyn EvalReporter>];
        let summary = run_evals(options).await.unwrap();
        assert_eq!(summary.failed, 1);
        assert_eq!(summary.passed, 0);
        assert_eq!(
            summary.results[0].error.as_deref(),
            Some("expected fixture failure")
        );
        assert_eq!(
            *reporter.events.lock().unwrap(),
            [
                "start:1",
                "eval-start:failed",
                "eval-complete:failed",
                "complete:1",
            ]
        );
    }

    #[tokio::test]
    async fn a_reporter_error_is_returned_after_all_completion_callbacks_drain() {
        #[derive(Default)]
        struct FailingReporter(Mutex<Vec<String>>);

        #[async_trait]
        impl EvalReporter for FailingReporter {
            async fn on_run_start(&self, _evals: &[Eval], _target: &Target) -> Result<(), String> {
                Ok(())
            }
            async fn on_eval_complete(
                &self,
                result: &EvalResult,
                _context: Option<&EvalCompleteContext>,
            ) -> Result<(), String> {
                self.0.lock().unwrap().push(result.id.clone());
                Err(format!("reporter failed for {}", result.id))
            }
            async fn on_run_complete(&self, _summary: &EvalRunSummary) -> Result<(), String> {
                panic!("a failed reporter queue must return its error before the final report")
            }
        }

        let reporter = Arc::new(FailingReporter::default());
        let mut options = options(vec![passing("first"), passing("second")]);
        options.max_concurrency = Some(1);
        options.reporters = vec![Arc::clone(&reporter) as Arc<dyn EvalReporter>];
        let error = run_evals(options).await.unwrap_err();
        assert_eq!(error, "reporter failed for first");
        assert_eq!(*reporter.0.lock().unwrap(), ["first", "second"]);
    }

    /// A live observer is allowed to outlast its eval body (for example an OAuth turn
    /// superseded by a later message). It must not keep the reporter's drain open.
    #[tokio::test]
    async fn an_unfinished_observer_does_not_hold_the_completed_run_report_open() {
        use adam_client::transport::{
            HttpTransport, TransportError, TransportRequest, TransportResponse,
        };
        use futures::StreamExt;

        struct OpenTurnTransport {
            scripted: ScriptedTransport,
            release: Arc<tokio::sync::Notify>,
        }

        #[async_trait]
        impl HttpTransport for OpenTurnTransport {
            async fn send(
                &self,
                request: TransportRequest,
            ) -> Result<TransportResponse, TransportError> {
                let is_stream = request.url.contains("/stream");
                let mut response = self.scripted.send(request).await?;
                if is_stream {
                    let release = Arc::clone(&self.release);
                    response.body =
                        Box::pin(response.body.chain(futures::stream::once(async move {
                            release.notified().await;
                            Err(TransportError::Other("test observer released".into()))
                        })));
                }
                Ok(response)
            }
        }

        let release = Arc::new(tokio::sync::Notify::new());
        let mut started = turn_started(0);
        if let adam_protocol::message::StreamEventBody::TurnStarted(data) = &mut started.body {
            data.trace = Some(adam_protocol::message::RuntimeTraceContext {
                is_remote: None,
                trace_id: "00000000000000000000000000000001".into(),
                span_id: "0000000000000001".into(),
                trace_flags: 1,
            });
        }
        let transport = Arc::new(OpenTurnTransport {
            scripted: ScriptedTransport::new(vec![crate::testing::stream_response(&[started])]),
            release: Arc::clone(&release),
        });
        let client = Arc::new(scripted_client(transport));
        let target = crate::target::create_eval_target_handle(
            Arc::clone(&client),
            TargetKind::Local,
            "http://eval.test",
            TargetCapabilities::default(),
        );
        let observer = eval_with("open-observer", |t| {
            Box::pin(async move {
                let live = t.target().watch_turn("session-1", Some(0))?;
                live.wait_for_event("turn.started", None).await?;
                Ok(())
            })
        });
        let reporter = Arc::new(RecordingReporter::default());
        let mut options = options(vec![observer]);
        options.client = client;
        options.target = target;
        options.reporters = vec![Arc::clone(&reporter) as Arc<dyn EvalReporter>];
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(1), run_evals(options)).await;
        release.notify_one();
        let summary = result
            .expect("a completed eval must drain its report without closing its live observer")
            .unwrap();
        assert_eq!(summary.passed, 1);
        assert_eq!(summary.failed, 0);
        assert_eq!(
            *reporter.events.lock().unwrap(),
            [
                "start:1",
                "eval-start:open-observer",
                "session-start:session-1",
                "eval-complete:open-observer",
                "complete:1",
            ]
        );
    }
}
