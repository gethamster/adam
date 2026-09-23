//! 1:1 ports of eve's `evals/runner/run-evals.test.ts`.
//!
//! eve mocks `executeTask` and `writeArtifacts`; adam runs the real runner, so each eval's
//! `test` body plays the mocked task (tracking concurrency, waiting on a release, driving
//! sessions) and the artifact case reads the written run directory back. Reporter-visible
//! eval fields stand in for eve's inspection of `executeTask`'s `evaluation` argument.
//!
//! Not portable: the negative, `NaN` and fractional `maxConcurrency` values of "rejects a
//! non-positive or non-integer maxConcurrency instead of spinning" (a `usize` type error); the
//! `0` case is ported.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_client::transport::ScriptedTransport;
use adam_client::types::CreateSessionOptions;
use adam_model::evaluate::EvaluationModel;
use adam_protocol::message::{RuntimeTraceContext, SessionStartedData, StreamEventBody};
use async_trait::async_trait;
use futures::future::BoxFuture;
use tokio::sync::Notify;

use super::reporters::types::{
    EvalCompleteContext, EvalReporter, EvalSessionStartEvent, EvalStartEvent,
};
use super::run_evals::{RunEvalsOptions, run_evals};
use crate::conformance::testing::*;
use crate::context::EvalContext;
use crate::testing::{
    SCRIPTED_DELIVERY_ID, accepted_response, scripted_client, stream_response_for,
};
use crate::types::{
    Eval, EvalAbort, EvalConfigInput, EvalDefinition, EvalInput, EvalJudgeConfig, EvalResult,
    EvalRunSummary, Target, TargetCapabilities, TargetKind,
};

fn create_eval(
    id: &str,
    test: impl Fn(EvalContext) -> BoxFuture<'static, Result<(), EvalAbort>> + Send + Sync + 'static,
) -> Eval {
    Eval {
        id: id.to_string(),
        definition: EvalDefinition {
            input: EvalInput::new(Arc::new(test)),
        },
    }
}

/// eve's `createEval(id)` with the default no-op `test`.
fn noop(id: &str) -> Eval {
    create_eval(id, |_| Box::pin(async { Ok(()) }))
}

fn config(input: EvalConfigInput) -> crate::types::EvalConfig {
    crate::define_eval_config(input).unwrap()
}

/// eve's `TEST_CONFIG`: a judge model and nothing else.
fn test_config() -> crate::types::EvalConfig {
    config(EvalConfigInput {
        judge: Some(judge("openai/gpt-5.4-mini")),
        ..Default::default()
    })
}

fn judge(model: &str) -> EvalJudgeConfig {
    EvalJudgeConfig {
        model: Some(EvaluationModel::Id(model.into())),
        model_options: None,
    }
}

fn options(evaluations: Vec<Eval>, transport: Arc<ScriptedTransport>) -> RunEvalsOptions {
    let client = Arc::new(scripted_client(transport));
    let target = crate::target::create_eval_target_handle(
        Arc::clone(&client),
        TargetKind::Local,
        "http://localhost",
        TargetCapabilities { dev_routes: true },
    );
    let mut options = RunEvalsOptions::new(
        evaluations,
        test_config(),
        target,
        client,
        std::env::temp_dir(),
    );
    options.write_artifacts = false;
    options
}

fn run(evaluations: Vec<Eval>) -> RunEvalsOptions {
    options(evaluations, Arc::new(ScriptedTransport::empty()))
}

/// Tracks how many task bodies run at once.
#[derive(Default)]
struct Concurrency {
    active: AtomicUsize,
    peak: AtomicUsize,
    started: Mutex<Vec<String>>,
}

impl Concurrency {
    fn enter(&self, id: &str) {
        self.started.lock().unwrap().push(id.to_string());
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
    }

    fn leave(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }

    fn started(&self) -> usize {
        self.started.lock().unwrap().len()
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }
}

/// An eval whose body enters, sleeps `ms`, and leaves.
fn timed(id: &str, concurrency: &Arc<Concurrency>, ms: u64) -> Eval {
    let concurrency = Arc::clone(concurrency);
    let id_owned = id.to_string();
    create_eval(id, move |_| {
        let concurrency = Arc::clone(&concurrency);
        let id = id_owned.clone();
        Box::pin(async move {
            concurrency.enter(&id);
            tokio::time::sleep(Duration::from_millis(ms)).await;
            concurrency.leave();
            Ok(())
        })
    })
}

/// Yields until `condition` holds, bounded so a regression fails instead of hanging.
async fn settle(condition: impl Fn() -> bool) {
    for _ in 0..1_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
}

/// A reporter recording eve's `seen` strings.
#[derive(Default)]
struct Seen {
    lines: Mutex<Vec<String>>,
    sessions: bool,
}

impl Seen {
    fn push(&self, line: String) {
        self.lines.lock().unwrap().push(line);
    }

    fn lines(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }
}

#[async_trait]
impl EvalReporter for Seen {
    async fn on_run_start(&self, evaluations: &[Eval], _target: &Target) -> Result<(), String> {
        let ids: Vec<&str> = evaluations.iter().map(|e| e.id.as_str()).collect();
        self.push(if self.sessions {
            "run:start".into()
        } else {
            format!("start:{}", ids.join(","))
        });
        Ok(())
    }

    async fn on_eval_start(&self, event: &EvalStartEvent) -> Result<(), String> {
        if self.sessions {
            self.push(format!("eval:start:{}", event.evaluation.id));
        }
        Ok(())
    }

    async fn on_session_start(&self, event: &EvalSessionStartEvent) -> Result<(), String> {
        if self.sessions {
            self.push(format!(
                "session:start:{}:{}",
                event.session_id, event.trace_context.trace_id
            ));
        }
        Ok(())
    }

    async fn on_eval_complete(
        &self,
        result: &EvalResult,
        context: Option<&EvalCompleteContext>,
    ) -> Result<(), String> {
        self.push(if self.sessions {
            format!(
                "eval:complete:{}:{}",
                result.id,
                context.map_or(0, |context| context.trace_contexts.len())
            )
        } else {
            format!("eval:{}", result.id)
        });
        Ok(())
    }

    async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String> {
        self.push(if self.sessions {
            "run:complete".into()
        } else {
            format!("complete:{}", summary.results.len())
        });
        Ok(())
    }
}

/// Records every eval-start event's evaluation, as eve inspects `executeTask`'s argument.
#[derive(Default)]
struct StartedEvals(Mutex<Vec<Eval>>);

#[async_trait]
impl EvalReporter for StartedEvals {
    async fn on_run_start(&self, _: &[Eval], _: &Target) -> Result<(), String> {
        Ok(())
    }
    async fn on_eval_start(&self, event: &EvalStartEvent) -> Result<(), String> {
        self.0.lock().unwrap().push(event.evaluation.clone());
        Ok(())
    }
    async fn on_eval_complete(
        &self,
        _: &EvalResult,
        _: Option<&EvalCompleteContext>,
    ) -> Result<(), String> {
        Ok(())
    }
    async fn on_run_complete(&self, _: &EvalRunSummary) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
async fn runs_up_to_eight_evals_in_parallel_when_max_concurrency_is_omitted() {
    let concurrency = Arc::new(Concurrency::default());
    let releases: Arc<HashMap<String, Arc<Notify>>> = Arc::new(
        (1..=9)
            .map(|index| (format!("eval-{index}"), Arc::new(Notify::new())))
            .collect(),
    );
    let evaluations: Vec<Eval> = (1..=9)
        .map(|index| {
            let id = format!("eval-{index}");
            let concurrency = Arc::clone(&concurrency);
            let release = Arc::clone(&releases[&id]);
            let id_owned = id.clone();
            create_eval(&id, move |_| {
                let concurrency = Arc::clone(&concurrency);
                let release = Arc::clone(&release);
                let id = id_owned.clone();
                Box::pin(async move {
                    concurrency.enter(&id);
                    release.notified().await;
                    concurrency.leave();
                    Ok(())
                })
            })
        })
        .collect();

    let running = tokio::spawn(run_evals(run(evaluations)));
    settle(|| concurrency.started() >= 8).await;
    settle(|| false).await;
    assert_eq!(concurrency.started(), 8);
    assert_eq!(concurrency.peak(), 8);

    releases["eval-1"].notify_one();
    settle(|| concurrency.started() >= 9).await;
    assert_eq!(concurrency.started(), 9);
    assert_eq!(concurrency.peak(), 8);

    for index in 2..=9 {
        releases[&format!("eval-{index}")].notify_one();
    }
    let summary = running.await.unwrap().unwrap();
    assert_eq!(summary.results.len(), 9);
    assert_eq!(summary.passed, 9);
    assert_eq!(summary.failed, 0);
    assert_eq!(summary.scored, 0);
    assert_eq!(summary.errored, 0);
}

#[tokio::test]
async fn rejects_a_non_positive_or_non_integer_max_concurrency_instead_of_spinning() {
    let concurrency = Arc::new(Concurrency::default());
    let mut options = run(vec![timed("one", &concurrency, 0)]);
    options.max_concurrency = Some(0);
    let error = run_evals(options).await.unwrap_err();
    assert!(error.contains("must be a positive integer"), "{error}");
    assert_eq!(concurrency.started(), 0);
}

#[tokio::test]
async fn respects_an_explicit_max_concurrency() {
    let concurrency = Arc::new(Concurrency::default());
    let mut options = run((1..=5)
        .map(|index| timed(&format!("eval-{index}"), &concurrency, 1))
        .collect());
    options.max_concurrency = Some(1);
    run_evals(options).await.unwrap();
    assert_eq!(concurrency.peak(), 1);
}

#[tokio::test]
async fn reports_results_in_discovery_order_regardless_of_completion_order() {
    let first = Arc::new(Notify::new());
    let second_done = Arc::new(AtomicUsize::new(0));
    let release = Arc::clone(&first);
    let done = Arc::clone(&second_done);
    let running = tokio::spawn(run_evals(run(vec![
        create_eval("a-first", move |_| {
            let release = Arc::clone(&release);
            Box::pin(async move {
                release.notified().await;
                Ok(())
            })
        }),
        create_eval("b-second", move |_| {
            let done = Arc::clone(&done);
            Box::pin(async move {
                done.store(1, Ordering::SeqCst);
                Ok(())
            })
        }),
    ])));
    settle(|| second_done.load(Ordering::SeqCst) == 1).await;
    first.notify_one();

    let summary = running.await.unwrap().unwrap();
    assert_eq!(
        summary
            .results
            .iter()
            .map(|result| result.id.as_str())
            .collect::<Vec<_>>(),
        ["a-first", "b-second"]
    );
}

#[tokio::test]
async fn drives_run_level_reporters_across_every_eval() {
    let reporter = Arc::new(Seen::default());
    let mut options = run(vec![noop("one"), noop("two")]);
    options.reporters = vec![Arc::clone(&reporter) as Arc<dyn EvalReporter>];
    options.max_concurrency = Some(1);
    run_evals(options).await.unwrap();
    assert_eq!(
        reporter.lines(),
        ["start:one,two", "eval:one", "eval:two", "complete:2"]
    );
}

#[tokio::test]
async fn reports_eval_and_traced_session_starts_before_completion() {
    let trace = RuntimeTraceContext {
        is_remote: None,
        span_id: "0123456789abcdef".into(),
        trace_flags: 1,
        trace_id: "0123456789abcdef0123456789abcdef".into(),
    };
    let stream_trace = trace.clone();
    let transport = Arc::new(ScriptedTransport::with_handler(move |request| {
        if request.url.contains("/stream") {
            stream_response_for(
                &[
                    event(StreamEventBody::SessionStarted(SessionStartedData {
                        invocation: None,
                        runtime: None,
                        trace: Some(stream_trace.clone()),
                    })),
                    turn_started(0),
                    message_completed("done"),
                    turn_completed(0),
                    session_waiting(),
                ],
                SCRIPTED_DELIVERY_ID,
            )
        } else {
            accepted_response("session-1", SCRIPTED_DELIVERY_ID)
        }
    }));
    let reporter = Arc::new(Seen {
        sessions: true,
        ..Seen::default()
    });
    let mut options = options(
        vec![create_eval("traced", |t| {
            Box::pin(async move {
                t.send_text("hi").await?;
                Ok(())
            })
        })],
        transport,
    );
    options.reporters = vec![Arc::clone(&reporter) as Arc<dyn EvalReporter>];
    options.max_concurrency = Some(1);
    run_evals(options).await.unwrap();

    assert_eq!(
        reporter.lines(),
        [
            "run:start".to_string(),
            "eval:start:traced".to_string(),
            format!("session:start:session-1:{}", trace.trace_id),
            "eval:complete:traced:1".to_string(),
            "run:complete".to_string(),
        ]
    );
}

#[tokio::test]
async fn streams_every_captured_workflow_run_id_through_verbose_output() {
    let created = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(ScriptedTransport::with_handler(move |request| {
        if request.url.contains("/stream") {
            return stream_response_for(
                &[
                    turn_started(0),
                    message_completed("done"),
                    turn_completed(0),
                    session_waiting(),
                ],
                SCRIPTED_DELIVERY_ID,
            );
        }
        let id = if request.url.contains("wrun_secondary") {
            "wrun_secondary"
        } else if request.url.contains("wrun_primary")
            || created.fetch_add(1, Ordering::SeqCst) == 0
        {
            "wrun_primary"
        } else {
            "wrun_secondary"
        };
        accepted_response(id, SCRIPTED_DELIVERY_ID)
    }));
    let logs: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
    let sink = Arc::clone(&logs);
    let mut options = options(
        vec![create_eval("delegation", |t| {
            Box::pin(async move {
                t.send_text("hi").await?;
                let secondary = t.session(CreateSessionOptions::default()).await?;
                secondary.send_text("hi").await?;
                Ok(())
            })
        })],
        transport,
    );
    options.on_eval_log = Some(Arc::new(move |id: &str, line: &str| {
        sink.lock()
            .unwrap()
            .push((id.to_string(), line.to_string()));
    }));
    run_evals(options).await.unwrap();

    let run_ids: Vec<(String, String)> = logs
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, line)| line.starts_with("workflow run id"))
        .cloned()
        .collect();
    assert_eq!(
        run_ids,
        [
            (
                "delegation".to_string(),
                "workflow run id (primary session): wrun_primary".to_string()
            ),
            (
                "delegation".to_string(),
                "workflow run id (secondary session): wrun_secondary".to_string()
            ),
        ]
    );
}

#[tokio::test]
async fn scopes_eval_defined_reporters_to_the_evals_referencing_them() {
    #[derive(Default)]
    struct Scoped(Mutex<Vec<String>>);

    #[async_trait]
    impl EvalReporter for Scoped {
        async fn on_run_start(&self, evaluations: &[Eval], _: &Target) -> Result<(), String> {
            let ids: Vec<&str> = evaluations.iter().map(|e| e.id.as_str()).collect();
            self.0
                .lock()
                .unwrap()
                .push(format!("start:{}", ids.join(",")));
            Ok(())
        }
        async fn on_eval_complete(
            &self,
            result: &EvalResult,
            _: Option<&EvalCompleteContext>,
        ) -> Result<(), String> {
            self.0.lock().unwrap().push(format!("eval:{}", result.id));
            Ok(())
        }
        async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String> {
            let ids: Vec<&str> = summary.results.iter().map(|r| r.id.as_str()).collect();
            self.0
                .lock()
                .unwrap()
                .push(format!("complete:{}", ids.join(",")));
            Ok(())
        }
    }

    let reporter = Arc::new(Scoped::default());
    let shared: Arc<dyn EvalReporter> = Arc::clone(&reporter) as Arc<dyn EvalReporter>;
    let mut one = noop("one");
    one.definition.input.reporters = vec![Arc::clone(&shared)];
    let mut two = noop("two");
    two.definition.input.reporters = vec![shared];
    let mut options = run(vec![one, two, noop("three")]);
    options.max_concurrency = Some(1);
    run_evals(options).await.unwrap();

    assert_eq!(
        *reporter.0.lock().unwrap(),
        ["start:one,two", "eval:one", "eval:two", "complete:one,two"]
    );
}

#[tokio::test]
async fn ignores_eval_defined_reporters_when_include_eval_reporters_is_false() {
    let reporter = Arc::new(Seen::default());
    let mut one = noop("one");
    one.definition.input.reporters = vec![Arc::clone(&reporter) as Arc<dyn EvalReporter>];
    let mut options = run(vec![one]);
    options.include_eval_reporters = false;
    run_evals(options).await.unwrap();
    assert!(reporter.lines().is_empty());
}

#[tokio::test]
async fn falls_back_to_the_config_judge_model_for_evals_without_their_own() {
    let started = Arc::new(StartedEvals::default());
    let mut overrides = noop("overrides");
    overrides.definition.input.judge = Some(judge("openai/gpt-5.4-override"));
    let mut options = run(vec![noop("uses-config"), overrides]);
    options.config = config(EvalConfigInput {
        judge: Some(judge("openai/gpt-5.4-mini")),
        ..Default::default()
    });
    options.reporters = vec![Arc::clone(&started) as Arc<dyn EvalReporter>];
    options.max_concurrency = Some(1);
    run_evals(options).await.unwrap();

    let seen: Vec<Option<String>> = started
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|evaluation| match &evaluation.judge {
            Some(EvalJudgeConfig {
                model: Some(EvaluationModel::Id(id)),
                ..
            }) => Some(id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        seen,
        [
            Some("openai/gpt-5.4-mini".to_string()),
            Some("openai/gpt-5.4-override".to_string())
        ]
    );
}

#[tokio::test]
async fn uses_config_max_concurrency_when_no_cli_override_is_set() {
    let concurrency = Arc::new(Concurrency::default());
    let mut options = run((1..=5)
        .map(|index| timed(&format!("eval-{index}"), &concurrency, 1))
        .collect());
    options.config = config(EvalConfigInput {
        judge: Some(judge("openai/gpt-5.4-mini")),
        max_concurrency: Some(2),
        ..Default::default()
    });
    run_evals(options).await.unwrap();
    assert_eq!(concurrency.peak(), 2);
}

#[tokio::test(start_paused = true)]
async fn applies_config_timeouts_while_preserving_eval_and_cli_overrides() {
    let started = Arc::new(StartedEvals::default());
    let mut uses_eval = noop("uses-eval");
    uses_eval.definition.input.timeout_ms = Some(2_000);
    let mut options = run(vec![noop("uses-config"), uses_eval]);
    options.config = config(EvalConfigInput {
        timeout_ms: Some(1_000),
        ..Default::default()
    });
    options.reporters = vec![Arc::clone(&started) as Arc<dyn EvalReporter>];
    options.max_concurrency = Some(1);
    run_evals(options).await.unwrap();
    let timeouts: Vec<(String, Option<u64>)> = started
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|evaluation| (evaluation.id.clone(), evaluation.timeout_ms))
        .collect();
    assert_eq!(
        timeouts,
        [
            ("uses-config".to_string(), Some(1_000)),
            ("uses-eval".to_string(), Some(2_000)),
        ]
    );

    // The CLI override wins over both: the task times out at 500ms, not 1s or 2s.
    let mut uses_cli = create_eval("uses-cli", |t| {
        Box::pin(async move {
            t.sleep(Some(60_000)).await?;
            Ok(())
        })
    });
    uses_cli.definition.input.timeout_ms = Some(2_000);
    let mut options = run(vec![uses_cli]);
    options.config = config(EvalConfigInput {
        timeout_ms: Some(1_000),
        ..Default::default()
    });
    options.timeout_ms = Some(500);
    let summary = run_evals(options).await.unwrap();
    let error = summary.results[0].error.clone().unwrap();
    assert!(error.starts_with("Eval timed out after 500ms."), "{error}");
}

#[tokio::test]
async fn drives_config_reporters_across_every_eval_and_dedupes_eval_references() {
    let reporter = Arc::new(Seen::default());
    let shared: Arc<dyn EvalReporter> = Arc::clone(&reporter) as Arc<dyn EvalReporter>;
    let mut one = noop("one");
    one.definition.input.reporters = vec![Arc::clone(&shared)];
    let mut options = run(vec![one, noop("two")]);
    options.config = config(EvalConfigInput {
        judge: Some(judge("openai/gpt-5.4-mini")),
        reporters: vec![shared],
        ..Default::default()
    });
    options.max_concurrency = Some(1);
    run_evals(options).await.unwrap();
    assert_eq!(
        reporter.lines(),
        ["start:one,two", "eval:one", "eval:two", "complete:2"]
    );
}

#[tokio::test]
async fn writes_run_artifacts_once_with_the_aggregated_summary() {
    let app_root =
        std::env::temp_dir().join(format!("adam-evals-run-artifacts-{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&app_root).await;
    let mut options = run(vec![noop("one")]);
    options.app_root = app_root.clone();
    options.write_artifacts = true;
    let summary = run_evals(options).await.unwrap();

    // `resolveArtifactDirectory(appRoot)` is `<appRoot>/.adam/evals/<timestamp>`, written once.
    let mut runs = std::fs::read_dir(app_root.join(".adam/evals"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(runs.len(), 1);
    let written: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(runs.remove(0).join("summary.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(written["evals"][0]["id"], "one");
    assert_eq!(written["passed"], summary.passed);
    let _ = tokio::fs::remove_dir_all(&app_root).await;
}
