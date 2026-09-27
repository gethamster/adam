//! The library entry point `adam eval` calls (`evals/cli/eval.ts`).
//!
//! `adam-cli` owns the clap surface; this module owns everything the command does, so the CLI
//! command body is `adam_evals::run(options).await`.
//!
//! eve's `defineEvalConfig({ setup, teardown })` run-wide shared-context lifecycle
//! (`runEvalCommand`'s try/finally) is ported here as `with_eval_lifecycle` wrapping
//! `run_against_target`. Titles from `eve/test/scenarios/eval-command-environment.scenario.test.ts`:
//!
//! - Already matched elsewhere in this module: "loads local env files before resolving a remote
//!   target", "writes all evals to one JUnit file".
//! - eve-only: "shuts down tracked sandbox handles after a local eval run" — `adam eval` always
//!   runs its target as a separate OS process (spawned and killed), so there is no in-process
//!   tracked-sandbox-handle registry shared between the eval runner and the dev server the way
//!   eve's single Node process has.
//! - Ported by this lifecycle (12 titles): "shares live setup resources with every eval and
//!   teardown", "runs setup once before local startup and tears down after server shutdown",
//!   "runs setup and teardown locally for a remote target", "tears down resources when local
//!   startup fails", "tears down resources and fails the command when an eval fails", "still
//!   tears down resources when server shutdown fails", "fails the command when teardown fails",
//!   "runs teardown without starting a target when setup fails", "preserves the setup error when
//!   teardown also fails", "runs teardown without a setup callback", "skips setup when listing
//!   evals", "skips setup when excluding all evals" (the last two are an eve `it.each`).

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use futures::future::BoxFuture;

use crate::cli::eval_client::create_eval_client;
use crate::cli::filter::filter_evals_by_tags;
use crate::registry::{LinkedEvalFile, resolve_registered_evals};
use crate::runner::discover::missing_config_message;
use crate::runner::reporters::types::EvalReporter;
use crate::runner::reporters::{Console, ConsoleReporterConfig, JUnit, JUnitReporterConfig};
use crate::runner::run_evals::{RunEvalsOptions, run_evals};
use crate::spawn::{SpawnTargetOptions, spawn_target};
use crate::target::{EvalTargetHandle, resolve_eval_target_handle};
use crate::types::{Eval, EvalConfig, EvalRunSummary, EvalSharedContext, TargetKind};
use adam_client::Client;

type Logger = Arc<dyn Fn(&str) + Send + Sync>;
/// Releases an acquired target (a spawned local server's graceful shutdown; `None` for a remote
/// `--url` target, which owns nothing to release).
type Release = Box<dyn FnOnce() -> BoxFuture<'static, Result<(), String>> + Send>;

/// Writes one line to stdout, matching eve's `evals/cli/eval-json-report.scenario.test.ts`
/// ("still exits when stdout $name"): a reader that closes the pipe early (or closes its
/// descriptor outright) must not turn a completed eval run into a crash. `println!` panics on any
/// write failure, so the default logger writes directly and swallows a broken pipe instead.
fn write_line_ignoring_broken_pipe(line: &str) {
    write_line_ignoring_broken_pipe_to(&mut std::io::stdout(), line);
}

/// The writer-generic form [`write_line_ignoring_broken_pipe`] delegates to, so a closed-pipe
/// reader can be simulated in a test without touching the test process's own stdout.
fn write_line_ignoring_broken_pipe_to(writer: &mut impl std::io::Write, line: &str) {
    if let Err(error) = writeln!(writer, "{line}")
        && error.kind() != std::io::ErrorKind::BrokenPipe
    {
        panic!("failed printing to stdout: {error}");
    }
}

/// The options `adam eval` passes through (`EvalCliOptions`).
pub struct RunOptions {
    /// Eval ids to run; empty runs everything discovered.
    pub eval_ids: Vec<String>,
    /// A deployed instance to run against instead of starting one locally (`--url`).
    pub url: Option<String>,
    /// Per-eval timeout override in milliseconds (`--timeout`).
    pub timeout_ms: Option<u64>,
    /// Maximum number of evals executing at once (`--max-concurrency`).
    pub max_concurrency: Option<usize>,
    /// Emit the summary as JSON instead of console output (`--json`).
    pub json: bool,
    /// Write a JUnit report to this path (`--junit`).
    pub junit: Option<PathBuf>,
    /// Ignore eval-defined and config reporters (`--skip-report`).
    pub skip_report: bool,
    /// Treat below-threshold soft assertions as failures (`--strict`).
    pub strict: bool,
    /// List the matching evals instead of running them (`--list`).
    pub list: bool,
    /// Only run evals carrying one of these tags (`--tag`).
    pub tags: Vec<String>,
    /// Never run evals carrying one of these tags (`--exclude-tag`).
    pub exclude_tags: Vec<String>,
    /// Print `t.log` lines as evals run (`--verbose`).
    pub verbose: bool,
    /// The application root (the eval package's directory).
    pub app_root: PathBuf,
    /// The eval files linked into this binary, from `adam_build::evals()`.
    pub linked_files: &'static [LinkedEvalFile],
    /// The run-wide configuration from `evals/evals.config.rs`.
    pub config: Option<EvalConfig>,
    /// How to start a local target when `url` is absent.
    pub spawn: Option<SpawnTargetOptions>,
    /// The agent name the target must report, to catch pointing at the wrong server.
    pub expected_agent_name: Option<String>,
    /// Sink for normal output. Defaults to stdout.
    pub log: Option<Logger>,
    /// Sink for error output. Defaults to stderr.
    pub error: Option<Logger>,
}

impl RunOptions {
    pub fn new(app_root: impl Into<PathBuf>, linked_files: &'static [LinkedEvalFile]) -> Self {
        Self {
            eval_ids: Vec::new(),
            url: None,
            timeout_ms: None,
            max_concurrency: None,
            json: false,
            junit: None,
            skip_report: false,
            strict: false,
            list: false,
            tags: Vec::new(),
            exclude_tags: Vec::new(),
            verbose: false,
            app_root: app_root.into(),
            linked_files,
            config: None,
            spawn: None,
            expected_agent_name: None,
            log: None,
            error: None,
        }
    }
}

impl std::fmt::Debug for RunOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunOptions")
            .field("eval_ids", &self.eval_ids)
            .field("url", &self.url)
            .field("list", &self.list)
            .field("strict", &self.strict)
            .finish_non_exhaustive()
    }
}

/// What one `adam eval` invocation produced.
#[derive(Debug)]
pub struct RunOutcome {
    /// `0` when every executed eval passed its gates (and soft thresholds under `--strict`),
    /// `1` when any eval failed, `2` for runner or configuration errors.
    pub exit_code: i32,
    /// The aggregated summary, absent for `--list` and for configuration errors.
    pub summary: Option<EvalRunSummary>,
}

impl RunOutcome {
    fn code(exit_code: i32) -> Self {
        Self {
            exit_code,
            summary: None,
        }
    }
}

/// Runs the `adam eval` command.
///
/// Exit codes: `0` when every executed eval passed its gate assertions (and soft thresholds
/// under `--strict`), `1` when any eval failed, `2` for runner or configuration errors (no evals
/// discovered, no evals matching `--tag`). When `--exclude-tag` removes every matching eval the
/// run succeeds with nothing executed.
pub async fn run(options: RunOptions) -> RunOutcome {
    let log: Logger = options
        .log
        .clone()
        .unwrap_or_else(|| Arc::new(|line: &str| write_line_ignoring_broken_pipe(line)));
    let error: Logger = options
        .error
        .clone()
        .unwrap_or_else(|| Arc::new(|line: &str| eprintln!("{line}")));

    let requested: Vec<String> = options.eval_ids.clone();
    let discovered = match resolve_registered_evals(options.linked_files) {
        Ok(evals) => evals,
        Err(message) => {
            error(&message);
            return RunOutcome::code(2);
        }
    };
    for entry in crate::registry::unlinked_registrations(options.linked_files) {
        error(&format!(
            "warning: the eval function `{}` in {} is outside the evals/ directory that adam_build::evals() links, so it will not run.",
            entry.name, entry.file
        ));
    }
    let discovered: Vec<Eval> = discovered
        .into_iter()
        .filter(|evaluation| {
            crate::runner::discover::matches_eval_filter(&evaluation.id, &requested)
        })
        .collect();

    if discovered.is_empty() {
        let discovery =
            crate::runner::discover::discover_eval_files(&options.app_root).unwrap_or_default();
        if !discovery.misplaced_dirs.is_empty() {
            error(&format!(
                "No evals found under evals/, but eval files are present inside agent/:\n{}\nadam eval only scans the top-level evals/ directory (a sibling of agent/). Move these files there.",
                discovery
                    .misplaced_dirs
                    .iter()
                    .map(|dir| format!("  - {dir}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        } else if !requested.is_empty() {
            error(&format!(
                "No evals found matching: {}",
                requested.join(", ")
            ));
        } else {
            error("No evals found. Create files under evals/ with the *.eval.rs extension.");
        }
        return RunOutcome::code(2);
    }

    let included = filter_evals_by_tags(&discovered, &options.tags, &[]);
    if included.is_empty() {
        error(&format!(
            "No evals matched the provided tags ({}).",
            options.tags.join(", ")
        ));
        return RunOutcome::code(2);
    }
    let evaluations = filter_evals_by_tags(&included, &[], &options.exclude_tags);

    // List mode reports the post-exclusion set — even when it is empty — so suite runners can
    // probe "does anything run here?" with `--list --json`.
    if options.list {
        print_eval_list(&evaluations, options.json, &log);
        return RunOutcome::code(0);
    }

    if evaluations.is_empty() {
        // Every matching eval was excluded. Unlike an include filter with no matches, this is a
        // legitimate "nothing applies to this run" outcome, so it succeeds.
        log(&format!(
            "All {} matching evals are excluded by tags ({}); nothing to run.",
            included.len(),
            options.exclude_tags.join(", ")
        ));
        return RunOutcome::code(0);
    }

    let Some(config) = options.config.clone() else {
        error(&missing_config_message());
        return RunOutcome::code(2);
    };

    with_eval_lifecycle(&config, &error, |shared_context| {
        Box::pin(run_against_target(
            &options,
            &config,
            evaluations,
            shared_context,
            &log,
            &error,
            || acquire_target(&options),
        ))
    })
    .await
}

/// Runs `config`'s run-wide `setup`/`teardown` around `body` (eve's `runEvalCommand` try/finally):
/// a setup failure skips `body` entirely and reports as a runner error (exit code 2); when
/// present, `teardown` always runs afterward with the same shared context, and its own failure
/// never masks a setup error already logged — it only forces the final exit code to at least 1.
async fn with_eval_lifecycle<'a>(
    config: &'a EvalConfig,
    error: &'a Logger,
    body: impl FnOnce(Option<EvalSharedContext>) -> BoxFuture<'a, RunOutcome> + 'a,
) -> RunOutcome {
    let shared_context = match &config.setup {
        None => None,
        Some(setup) => match setup().await {
            Ok(context) => context,
            Err(abort) => {
                error(&abort.to_string());
                if let Some(teardown) = &config.teardown
                    && let Err(abort) = teardown(None).await
                {
                    error(&format!("Eval cleanup failed: {abort}"));
                }
                return RunOutcome::code(2);
            }
        },
    };

    let mut outcome = body(shared_context.clone()).await;

    if let Some(teardown) = &config.teardown
        && let Err(abort) = teardown(shared_context).await
    {
        error(&format!("Eval cleanup failed: {abort}"));
        outcome.exit_code = outcome.exit_code.max(1);
    }

    outcome
}

/// A target acquired for one run: its client and handle, plus how to release it afterward.
pub(crate) struct TargetAcquisition {
    client: Arc<Client>,
    target: EvalTargetHandle,
    release: Option<Release>,
}

/// Failure to acquire a target. `release`, when present, still needs to run (a local server was
/// created but never reported healthy).
pub(crate) struct AcquireFailure {
    message: String,
    release: Option<Release>,
}

/// Starts (or connects to) the target `run_against_target` runs against: `--url` connects to a
/// deployed instance directly; otherwise a local server is spawned and health-waited.
pub(crate) async fn acquire_target(
    options: &RunOptions,
) -> Result<TargetAcquisition, AcquireFailure> {
    let (kind, url, release) = match &options.url {
        Some(url) => (TargetKind::Remote, url.clone(), None),
        None => {
            let spawn_options = options
                .spawn
                .clone()
                .unwrap_or_else(|| SpawnTargetOptions::new(options.app_root.clone()));
            match spawn_target(spawn_options).await {
                Ok(target) => {
                    let url = target.url().to_string();
                    let release: Release = Box::new(move || Box::pin(target.shutdown()));
                    (TargetKind::Local, url, Some(release))
                }
                Err(message) => {
                    return Err(AcquireFailure {
                        message,
                        release: None,
                    });
                }
            }
        }
    };

    let client = create_eval_client(kind, &url);
    match resolve_eval_target_handle(
        Arc::clone(&client),
        kind,
        &url,
        options.expected_agent_name.as_deref(),
    )
    .await
    {
        Ok(target) => Ok(TargetAcquisition {
            client,
            target,
            release,
        }),
        Err(message) => Err(AcquireFailure { message, release }),
    }
}

/// Runs `evaluations` against an acquired target, reporting (never discarding) a release failure
/// as eve's finally-block cleanup does, and forcing the exit code to at least 1 when it happens.
pub(crate) async fn run_against_target<A, AFut>(
    options: &RunOptions,
    config: &EvalConfig,
    evaluations: Vec<Eval>,
    shared_context: Option<EvalSharedContext>,
    log: &Logger,
    error: &Logger,
    acquire: A,
) -> RunOutcome
where
    A: FnOnce() -> AFut,
    AFut: Future<Output = Result<TargetAcquisition, AcquireFailure>>,
{
    let acquisition = match acquire().await {
        Ok(acquisition) => acquisition,
        Err(failure) => {
            error(&failure.message);
            release_target(failure.release, error).await;
            return RunOutcome::code(2);
        }
    };

    let mut reporters: Vec<Arc<dyn EvalReporter>> = Vec::new();
    if !options.json {
        reporters.push(Console(ConsoleReporterConfig::default()));
    }
    if let Some(path) = &options.junit {
        reporters.push(JUnit(JUnitReporterConfig::new(path)));
    }

    let verbose_log = Arc::clone(log);
    let mut run_options = RunEvalsOptions::new(
        evaluations,
        config.clone(),
        acquisition.target,
        acquisition.client,
        options.app_root.clone(),
    );
    run_options.shared_context = shared_context;
    run_options.reporters = reporters;
    run_options.include_eval_reporters = !options.skip_report;
    run_options.max_concurrency = options.max_concurrency;
    run_options.timeout_ms = options.timeout_ms;
    run_options.on_eval_log = options.verbose.then(|| {
        Arc::new(move |eval_id: &str, message: &str| verbose_log(&format!("[{eval_id}] {message}")))
            as Arc<dyn Fn(&str, &str) + Send + Sync>
    });

    let summary = match run_evals(run_options).await {
        Ok(summary) => summary,
        Err(message) => {
            error(&message);
            release_target(acquisition.release, error).await;
            return RunOutcome::code(2);
        }
    };

    let mut exit_code_floor = 0;
    if let Some(release) = acquisition.release
        && let Err(message) = release().await
    {
        error(&format!("Eval cleanup failed: {message}"));
        exit_code_floor = 1;
    }

    if options.json {
        log(&render_summary_json(&summary));
    }

    // Gate failures (which include execution errors) always fail the exit code. Low scores are
    // soft data unless --strict turns threshold misses into failures.
    let has_failures = summary.failed > 0;
    let has_strict_misses = options.strict && summary.scored > 0;
    let exit_code = i32::from(has_failures || has_strict_misses).max(exit_code_floor);
    RunOutcome {
        exit_code,
        summary: Some(summary),
    }
}

/// Releases an acquired (or partially acquired) target, reporting a failure as eve's finally-block
/// cleanup does, rather than discarding it.
async fn release_target(release: Option<Release>, error: &Logger) {
    let Some(release) = release else { return };
    if let Err(message) = release().await {
        error(&format!("Eval cleanup failed: {message}"));
    }
}

fn print_eval_list(evaluations: &[Eval], json: bool, log: &Logger) {
    if json {
        let listing: Vec<adam_protocol::JsonValue> = evaluations
            .iter()
            .map(|evaluation| {
                adam_protocol::JsonValue::Object(crate::types::json_map([
                    (
                        "id".into(),
                        adam_protocol::JsonValue::String(evaluation.id.clone()),
                    ),
                    (
                        "description".into(),
                        match &evaluation.description {
                            None => adam_protocol::JsonValue::Null,
                            Some(text) => adam_protocol::JsonValue::String(text.clone()),
                        },
                    ),
                    (
                        "tags".into(),
                        adam_protocol::JsonValue::Array(
                            evaluation
                                .tags
                                .iter()
                                .map(|tag| adam_protocol::JsonValue::String(tag.clone()))
                                .collect(),
                        ),
                    ),
                ]))
            })
            .collect();
        log(&serde_json::to_string_pretty(&listing).unwrap_or_else(|_| "[]".to_string()));
        return;
    }

    for evaluation in evaluations {
        let description = match &evaluation.description {
            None => String::new(),
            Some(text) => format!(" — {text}"),
        };
        let tags = if evaluation.tags.is_empty() {
            String::new()
        } else {
            format!(" [{}]", evaluation.tags.join(", "))
        };
        log(&format!("{}{tags}{description}", evaluation.id));
    }
}

/// Renders the summary as the JSON `--json` prints.
pub fn render_summary_json(summary: &EvalRunSummary) -> String {
    let value = adam_protocol::JsonValue::Object(crate::types::json_map([
        (
            "target".into(),
            serde_json::to_value(&summary.target).unwrap_or(adam_protocol::JsonValue::Null),
        ),
        (
            "startedAt".into(),
            adam_protocol::JsonValue::String(summary.started_at.clone()),
        ),
        (
            "completedAt".into(),
            adam_protocol::JsonValue::String(summary.completed_at.clone()),
        ),
        ("passed".into(), summary.passed.into()),
        ("failed".into(), summary.failed.into()),
        ("scored".into(), summary.scored.into()),
        ("skipped".into(), summary.skipped.into()),
        ("errored".into(), summary.errored.into()),
        (
            "results".into(),
            adam_protocol::JsonValue::Array(
                summary
                    .results
                    .iter()
                    .map(|result| {
                        adam_protocol::JsonValue::Object(crate::types::json_map([
                            (
                                "id".into(),
                                adam_protocol::JsonValue::String(result.id.clone()),
                            ),
                            (
                                "verdict".into(),
                                adam_protocol::JsonValue::String(result.verdict.to_string()),
                            ),
                            (
                                "status".into(),
                                adam_protocol::JsonValue::String(result.result.status.to_string()),
                            ),
                            ("output".into(), result.result.output.clone()),
                            (
                                "assertions".into(),
                                serde_json::to_value(&result.assertions)
                                    .unwrap_or(adam_protocol::JsonValue::Null),
                            ),
                            (
                                "error".into(),
                                match &result.error {
                                    None => adam_protocol::JsonValue::Null,
                                    Some(error) => adam_protocol::JsonValue::String(error.clone()),
                                },
                            ),
                            (
                                "skipReason".into(),
                                match &result.skip_reason {
                                    None => adam_protocol::JsonValue::Null,
                                    Some(reason) => {
                                        adam_protocol::JsonValue::String(reason.clone())
                                    }
                                },
                            ),
                        ]))
                    })
                    .collect(),
            ),
        ),
    ]));
    serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn sinks() -> (
        Logger,
        Logger,
        Arc<Mutex<Vec<String>>>,
        Arc<Mutex<Vec<String>>>,
    ) {
        let out = Arc::new(Mutex::new(Vec::new()));
        let err = Arc::new(Mutex::new(Vec::new()));
        let out_sink = Arc::clone(&out);
        let err_sink = Arc::clone(&err);
        (
            Arc::new(move |line: &str| out_sink.lock().unwrap().push(line.to_string())),
            Arc::new(move |line: &str| err_sink.lock().unwrap().push(line.to_string())),
            out,
            err,
        )
    }

    fn options(out: Logger, err: Logger) -> RunOptions {
        let mut options = RunOptions::new(std::env::temp_dir(), &[]);
        options.log = Some(out);
        options.error = Some(err);
        options
    }

    fn last_error(errors: &Arc<Mutex<Vec<String>>>) -> String {
        errors
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("an error was reported")
    }

    #[tokio::test]
    async fn no_discovered_evals_exits_two_with_guidance() {
        let (out, err, _, errors) = sinks();
        let outcome = run(options(out, err)).await;
        assert_eq!(outcome.exit_code, 2);
        assert!(outcome.summary.is_none());
        assert!(last_error(&errors).starts_with("No evals found."));
    }

    #[tokio::test]
    async fn requested_ids_that_match_nothing_name_them() {
        let (out, err, _, errors) = sinks();
        let mut options = options(out, err);
        options.eval_ids = vec!["weather".into()];
        assert_eq!(run(options).await.exit_code, 2);
        assert_eq!(last_error(&errors), "No evals found matching: weather");
    }

    #[tokio::test]
    async fn an_eval_outside_the_linked_tree_is_warned_about() {
        // This crate's own `#[adam::eval]` test registrations are outside any linked
        // `evals/` tree, so an empty linked table reports them.
        let (out, err, _, errors) = sinks();
        run(options(out, err)).await;
        let warnings: Vec<String> = errors
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.starts_with("warning: the eval function"))
            .cloned()
            .collect();
        assert!(
            warnings
                .iter()
                .any(|line| line.contains("`sample_eval`") && line.contains("registry.rs")),
            "{warnings:?}"
        );
    }

    #[test]
    fn the_json_summary_names_every_result() {
        use crate::types::{EvalResult, EvalTaskResult, EvalVerdict, Target, TargetCapabilities};
        let summary = EvalRunSummary {
            target: Target {
                kind: TargetKind::Local,
                url: "http://eval.test".into(),
                capabilities: TargetCapabilities::default(),
            },
            results: vec![EvalResult {
                id: "weather".into(),
                result: EvalTaskResult::default(),
                assertions: Vec::new(),
                verdict: EvalVerdict::Passed,
                error: None,
                skip_reason: None,
                started_at: "2026-01-01T00:00:00.000Z".into(),
                completed_at: "2026-01-01T00:00:01.000Z".into(),
            }],
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:02.000Z".into(),
            passed: 1,
            failed: 0,
            scored: 0,
            skipped: 0,
            errored: 0,
        };
        let json: adam_protocol::JsonValue =
            serde_json::from_str(&render_summary_json(&summary)).unwrap();
        assert_eq!(json["passed"], serde_json::json!(1));
        assert_eq!(json["results"][0]["id"], serde_json::json!("weather"));
        assert_eq!(json["target"]["kind"], serde_json::json!("local"));
    }

    #[test]
    fn the_plain_listing_shows_tags_and_descriptions() {
        use crate::types::{EvalDefinition, EvalInput};
        let (out, _, lines, _) = sinks();
        let mut input = EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) })));
        input.description = Some("checks the weather".into());
        input.tags = vec!["smoke".into()];
        let evaluations = vec![Eval {
            id: "weather".into(),
            definition: EvalDefinition { input },
        }];
        print_eval_list(&evaluations, false, &out);
        assert_eq!(
            lines.lock().unwrap()[0],
            "weather [smoke] — checks the weather"
        );
    }

    #[test]
    fn the_json_listing_is_machine_readable() {
        use crate::types::{EvalDefinition, EvalInput};
        let (out, _, lines, _) = sinks();
        let evaluations = vec![Eval {
            id: "weather".into(),
            definition: EvalDefinition {
                input: EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) }))),
            },
        }];
        print_eval_list(&evaluations, true, &out);
        let json: adam_protocol::JsonValue =
            serde_json::from_str(&lines.lock().unwrap()[0]).unwrap();
        assert_eq!(json[0]["id"], serde_json::json!("weather"));
        assert_eq!(json[0]["tags"], serde_json::json!([]));
    }

    /// `evals/cli/eval-json-report.scenario.test.ts`: "still exits when stdout $name" — writing
    /// the report to a pipe whose reader is already gone must not panic. A real OS pipe with the
    /// read end closed reproduces the broken-pipe error the closed/close-early stdout modes cause
    /// in eve's fixture, without touching the test process's own stdout.
    #[cfg(unix)]
    #[test]
    fn does_not_panic_when_the_report_s_reader_is_already_gone() {
        use std::os::fd::FromRawFd;

        let mut fds = [0; 2];
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        let [read_fd, write_fd] = fds;
        assert_eq!(unsafe { libc::close(read_fd) }, 0);
        let mut write_end = unsafe { std::fs::File::from_raw_fd(write_fd) };

        write_line_ignoring_broken_pipe_to(&mut write_end, &"A".repeat(2_000_000));
    }
}

/// Ports the 12 `defineEvalConfig({ setup, teardown })` titles from
/// `eve/test/scenarios/eval-command-environment.scenario.test.ts` (see the module doc comment
/// above for the full title list and the two titles that stay eve-only / already-matched).
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::context::EvalContext;
    use crate::types::{
        EvalAbort, EvalConfigInput, EvalDefinition, EvalInput, EvalSetupFn, EvalTeardownFn,
        TargetCapabilities, eval_setup, eval_teardown,
    };
    use adam_client::transport::ScriptedTransport;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn sinks() -> (
        Logger,
        Logger,
        Arc<Mutex<Vec<String>>>,
        Arc<Mutex<Vec<String>>>,
    ) {
        let out = Arc::new(Mutex::new(Vec::new()));
        let err = Arc::new(Mutex::new(Vec::new()));
        let out_sink = Arc::clone(&out);
        let err_sink = Arc::clone(&err);
        (
            Arc::new(move |line: &str| out_sink.lock().unwrap().push(line.to_string())),
            Arc::new(move |line: &str| err_sink.lock().unwrap().push(line.to_string())),
            out,
            err,
        )
    }

    fn config_with(setup: Option<EvalSetupFn>, teardown: Option<EvalTeardownFn>) -> EvalConfig {
        EvalConfig {
            input: EvalConfigInput {
                setup,
                teardown,
                ..EvalConfigInput::default()
            },
        }
    }

    fn passing(id: &str) -> Eval {
        Eval {
            id: id.to_string(),
            definition: EvalDefinition {
                input: EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) }))),
            },
        }
    }

    fn scripted_target() -> (Arc<Client>, EvalTargetHandle) {
        let client = Arc::new(crate::testing::scripted_client(Arc::new(
            ScriptedTransport::empty(),
        )));
        let target = crate::target::create_eval_target_handle(
            Arc::clone(&client),
            TargetKind::Local,
            crate::testing::SCRIPTED_HOST,
            TargetCapabilities::default(),
        );
        (client, target)
    }

    // -- "runs teardown without starting a target when setup fails" ------------------------

    #[tokio::test]
    async fn runs_teardown_without_starting_a_target_when_setup_fails() {
        let body_calls = Arc::new(AtomicUsize::new(0));
        let teardown_calls = Arc::new(AtomicUsize::new(0));
        let teardown_counter = Arc::clone(&teardown_calls);
        let config = config_with(
            Some(eval_setup(|| async {
                Err::<(), _>(EvalAbort::failed("setup boom"))
            })),
            Some(eval_teardown(move |context| {
                let teardown_counter = Arc::clone(&teardown_counter);
                async move {
                    teardown_counter.fetch_add(1, Ordering::SeqCst);
                    assert!(context.is_none());
                    Ok(())
                }
            })),
        );
        let (_, err, _, errors) = sinks();
        let body_counter = Arc::clone(&body_calls);
        let outcome = with_eval_lifecycle(&config, &err, move |_context| {
            body_counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { RunOutcome::code(0) })
        })
        .await;

        assert_eq!(outcome.exit_code, 2);
        assert_eq!(body_calls.load(Ordering::SeqCst), 0);
        assert_eq!(teardown_calls.load(Ordering::SeqCst), 1);
        assert!(
            errors
                .lock()
                .unwrap()
                .iter()
                .any(|line| line.contains("setup boom"))
        );
    }

    // -- "preserves the setup error when teardown also fails" ------------------------------

    #[tokio::test]
    async fn preserves_the_setup_error_when_teardown_also_fails() {
        let config = config_with(
            Some(eval_setup(|| async {
                Err::<(), _>(EvalAbort::failed("setup boom"))
            })),
            Some(eval_teardown(|_context| async {
                Err(EvalAbort::failed("teardown boom"))
            })),
        );
        let (_, err, _, errors) = sinks();
        let outcome = with_eval_lifecycle(&config, &err, |_context| {
            Box::pin(async { RunOutcome::code(0) })
        })
        .await;

        assert_eq!(outcome.exit_code, 2);
        let errors = errors.lock().unwrap();
        assert!(errors.iter().any(|line| line.contains("setup boom")));
        assert!(
            errors
                .iter()
                .any(|line| line == "Eval cleanup failed: teardown boom")
        );
    }

    // -- "tears down resources and fails the command when an eval fails" -------------------

    #[tokio::test]
    async fn tears_down_resources_and_fails_the_command_when_an_eval_fails() {
        let teardown_context = Arc::new(Mutex::new(None));
        let recorded = Arc::clone(&teardown_context);
        let config = config_with(
            Some(eval_setup(|| async { Ok::<_, EvalAbort>(7_u32) })),
            Some(eval_teardown(move |context| {
                let recorded = Arc::clone(&recorded);
                async move {
                    *recorded.lock().unwrap() =
                        context.map(|value| *value.downcast_ref::<u32>().unwrap());
                    Ok(())
                }
            })),
        );
        let (_, err, _, _) = sinks();
        let outcome = with_eval_lifecycle(&config, &err, |_context| {
            Box::pin(async {
                RunOutcome {
                    exit_code: 1,
                    summary: None,
                }
            })
        })
        .await;

        assert_eq!(outcome.exit_code, 1);
        assert_eq!(*teardown_context.lock().unwrap(), Some(7));
    }

    // -- "fails the command when teardown fails" -------------------------------------------

    #[tokio::test]
    async fn fails_the_command_when_teardown_fails() {
        let config = config_with(
            None,
            Some(eval_teardown(|_context| async {
                Err(EvalAbort::failed("teardown boom"))
            })),
        );
        let (_, err, _, errors) = sinks();
        let outcome = with_eval_lifecycle(&config, &err, |_context| {
            Box::pin(async { RunOutcome::code(0) })
        })
        .await;

        assert_eq!(outcome.exit_code, 1);
        assert!(
            errors
                .lock()
                .unwrap()
                .iter()
                .any(|line| line == "Eval cleanup failed: teardown boom")
        );
    }

    // -- "runs teardown without a setup callback" -------------------------------------------

    #[tokio::test]
    async fn runs_teardown_without_a_setup_callback() {
        let teardown_calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&teardown_calls);
        let config = config_with(
            None,
            Some(eval_teardown(move |context| {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    assert!(context.is_none());
                    Ok(())
                }
            })),
        );
        let (_, err, _, _) = sinks();
        let outcome = with_eval_lifecycle(&config, &err, |context| {
            assert!(context.is_none());
            Box::pin(async { RunOutcome::code(0) })
        })
        .await;

        assert_eq!(outcome.exit_code, 0);
        assert_eq!(teardown_calls.load(Ordering::SeqCst), 1);
    }

    // -- "shares live setup resources with every eval and teardown" ------------------------

    struct TestDatabase(AtomicUsize);
    impl TestDatabase {
        fn query(&self) -> usize {
            self.0.fetch_add(1, Ordering::SeqCst) + 1
        }
    }

    #[tokio::test]
    async fn shares_live_setup_resources_with_every_eval_and_teardown() {
        let config = config_with(
            Some(eval_setup(|| async {
                let db = TestDatabase(AtomicUsize::new(0));
                db.query();
                Ok::<_, EvalAbort>(db)
            })),
            Some(eval_teardown(|context| async move {
                let db = context.expect("shared context");
                let db = db.downcast_ref::<TestDatabase>().unwrap();
                assert_eq!(db.0.load(Ordering::SeqCst), 3);
                Ok(())
            })),
        );

        let eval_a = Eval {
            id: "a".into(),
            definition: EvalDefinition {
                input: EvalInput::new(Arc::new(|t: EvalContext| {
                    Box::pin(async move {
                        t.context::<TestDatabase>()
                            .expect("shared database")
                            .query();
                        Ok(())
                    })
                })),
            },
        };
        let eval_b = Eval {
            id: "b".into(),
            definition: EvalDefinition {
                input: EvalInput::new(Arc::new(|t: EvalContext| {
                    Box::pin(async move {
                        t.context::<TestDatabase>()
                            .expect("shared database")
                            .query();
                        Ok(())
                    })
                })),
            },
        };

        let (client, target) = scripted_target();
        let (_, err, _, _) = sinks();
        let run_config = config.clone();
        let outcome = with_eval_lifecycle(&config, &err, move |shared_context| {
            Box::pin(async move {
                let mut run_options = RunEvalsOptions::new(
                    vec![eval_a, eval_b],
                    run_config,
                    target,
                    client,
                    std::env::temp_dir(),
                );
                run_options.shared_context = shared_context;
                run_options.write_artifacts = false;
                match run_evals(run_options).await {
                    Ok(summary) => RunOutcome {
                        exit_code: i32::from(summary.failed > 0),
                        summary: Some(summary),
                    },
                    Err(_) => RunOutcome::code(2),
                }
            })
        })
        .await;

        assert_eq!(outcome.exit_code, 0);
    }

    // -- "runs setup once before local startup and tears down after server shutdown" -------

    #[tokio::test]
    async fn runs_setup_once_before_local_startup_and_tears_down_after_server_shutdown() {
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let setup_events = Arc::clone(&events);
        let teardown_events = Arc::clone(&events);
        let config = config_with(
            Some(eval_setup(move || {
                let setup_events = Arc::clone(&setup_events);
                async move {
                    setup_events.lock().unwrap().push("setup");
                    Ok::<_, EvalAbort>(())
                }
            })),
            Some(eval_teardown(move |_context| {
                let teardown_events = Arc::clone(&teardown_events);
                async move {
                    teardown_events.lock().unwrap().push("teardown");
                    Ok(())
                }
            })),
        );

        let (out, err, _, _) = sinks();
        let run_opts = RunOptions::new(std::env::temp_dir(), &[]);
        let acquire_events = Arc::clone(&events);
        let release_events = Arc::clone(&events);

        let outcome = with_eval_lifecycle(&config, &err, |shared_context| {
            Box::pin(run_against_target(
                &run_opts,
                &config,
                vec![passing("a")],
                shared_context,
                &out,
                &err,
                move || {
                    let release_events = Arc::clone(&release_events);
                    async move {
                        acquire_events.lock().unwrap().push("acquire");
                        let (client, target) = scripted_target();
                        let release: Release = Box::new(move || {
                            Box::pin(async move {
                                release_events.lock().unwrap().push("release");
                                Ok(())
                            })
                        });
                        Ok(TargetAcquisition {
                            client,
                            target,
                            release: Some(release),
                        })
                    }
                },
            ))
        })
        .await;

        assert_eq!(outcome.exit_code, 0);
        assert_eq!(
            events.lock().unwrap().as_slice(),
            ["setup", "acquire", "release", "teardown"]
        );
    }

    // -- "runs setup and teardown locally for a remote target" -----------------------------

    #[tokio::test]
    async fn runs_setup_and_teardown_locally_for_a_remote_target() {
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let setup_events = Arc::clone(&events);
        let teardown_events = Arc::clone(&events);
        let config = config_with(
            Some(eval_setup(move || {
                let setup_events = Arc::clone(&setup_events);
                async move {
                    setup_events.lock().unwrap().push("setup");
                    Ok::<_, EvalAbort>(())
                }
            })),
            Some(eval_teardown(move |_context| {
                let teardown_events = Arc::clone(&teardown_events);
                async move {
                    teardown_events.lock().unwrap().push("teardown");
                    Ok(())
                }
            })),
        );

        let (out, err, _, _) = sinks();
        let run_opts = RunOptions::new(std::env::temp_dir(), &[]);
        let acquire_events = Arc::clone(&events);

        let outcome = with_eval_lifecycle(&config, &err, |shared_context| {
            Box::pin(run_against_target(
                &run_opts,
                &config,
                vec![passing("a")],
                shared_context,
                &out,
                &err,
                move || {
                    let acquire_events = Arc::clone(&acquire_events);
                    async move {
                        acquire_events.lock().unwrap().push("acquire");
                        let (client, target) = scripted_target();
                        Ok(TargetAcquisition {
                            client,
                            target,
                            release: None,
                        })
                    }
                },
            ))
        })
        .await;

        assert_eq!(outcome.exit_code, 0);
        assert_eq!(
            events.lock().unwrap().as_slice(),
            ["setup", "acquire", "teardown"]
        );
    }

    // -- "tears down resources when local startup fails" -----------------------------------

    #[tokio::test]
    async fn tears_down_resources_when_local_startup_fails() {
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let setup_events = Arc::clone(&events);
        let teardown_events = Arc::clone(&events);
        let config = config_with(
            Some(eval_setup(move || {
                let setup_events = Arc::clone(&setup_events);
                async move {
                    setup_events.lock().unwrap().push("setup");
                    Ok::<_, EvalAbort>(())
                }
            })),
            Some(eval_teardown(move |_context| {
                let teardown_events = Arc::clone(&teardown_events);
                async move {
                    teardown_events.lock().unwrap().push("teardown");
                    Ok(())
                }
            })),
        );

        let (out, err, _, errors) = sinks();
        let run_opts = RunOptions::new(std::env::temp_dir(), &[]);

        let outcome = with_eval_lifecycle(&config, &err, |shared_context| {
            Box::pin(run_against_target(
                &run_opts,
                &config,
                vec![passing("a")],
                shared_context,
                &out,
                &err,
                || async {
                    Err(AcquireFailure {
                        message: "boom".into(),
                        release: None,
                    })
                },
            ))
        })
        .await;

        assert_eq!(outcome.exit_code, 2);
        assert_eq!(events.lock().unwrap().as_slice(), ["setup", "teardown"]);
        assert!(errors.lock().unwrap().iter().any(|line| line == "boom"));
    }

    // -- "still tears down resources when server shutdown fails" ---------------------------

    #[tokio::test]
    async fn still_tears_down_resources_when_server_shutdown_fails() {
        let teardown_calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&teardown_calls);
        let config = config_with(
            None,
            Some(eval_teardown(move |_context| {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })),
        );

        let (out, err, _, errors) = sinks();
        let run_opts = RunOptions::new(std::env::temp_dir(), &[]);

        let outcome = with_eval_lifecycle(&config, &err, |shared_context| {
            Box::pin(run_against_target(
                &run_opts,
                &config,
                vec![passing("a")],
                shared_context,
                &out,
                &err,
                || async {
                    let (client, target) = scripted_target();
                    let release: Release =
                        Box::new(|| Box::pin(async { Err("shutdown boom".to_string()) }));
                    Ok(TargetAcquisition {
                        client,
                        target,
                        release: Some(release),
                    })
                },
            ))
        })
        .await;

        assert_eq!(outcome.exit_code, 1);
        assert_eq!(teardown_calls.load(Ordering::SeqCst), 1);
        assert!(
            errors
                .lock()
                .unwrap()
                .iter()
                .any(|line| line == "Eval cleanup failed: shutdown boom")
        );
    }

    // -- "skips setup when listing evals" / "skips setup when excluding all evals" --------
    // (eve's `it.each` of 2)

    #[adam_macros::eval(tags: ["lifecycle-probe"])]
    async fn lifecycle_probe_eval(_t: EvalContext) -> Result<(), EvalAbort> {
        Ok(())
    }

    fn probe_linked_files() -> &'static [LinkedEvalFile] {
        let entry = crate::registry::registered_evals()
            .into_iter()
            .find(|entry| entry.name == "lifecycle_probe_eval")
            .expect("lifecycle_probe_eval is registered");
        Box::leak(Box::new([LinkedEvalFile {
            id: "lifecycle-probe",
            path: entry.file,
        }]))
    }

    fn run_options(out: Logger, err: Logger) -> RunOptions {
        let mut options = RunOptions::new(std::env::temp_dir(), probe_linked_files());
        options.log = Some(out);
        options.error = Some(err);
        options
    }

    #[tokio::test]
    async fn skips_setup_when_listing_evals() {
        let setup_calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&setup_calls);
        let config = config_with(
            Some(eval_setup(move || {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, EvalAbort>(())
                }
            })),
            None,
        );
        let (out, err, lines, _) = sinks();
        let mut options = run_options(out, err);
        options.list = true;
        options.config = Some(config);

        let outcome = run(options).await;

        assert_eq!(outcome.exit_code, 0);
        assert_eq!(setup_calls.load(Ordering::SeqCst), 0);
        assert!(
            lines
                .lock()
                .unwrap()
                .iter()
                .any(|line| line.starts_with("lifecycle-probe"))
        );
    }

    #[tokio::test]
    async fn skips_setup_when_excluding_all_evals() {
        let setup_calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&setup_calls);
        let config = config_with(
            Some(eval_setup(move || {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, EvalAbort>(())
                }
            })),
            None,
        );
        let (out, err, lines, _) = sinks();
        let mut options = run_options(out, err);
        options.exclude_tags = vec!["lifecycle-probe".into()];
        options.config = Some(config);

        let outcome = run(options).await;

        assert_eq!(outcome.exit_code, 0);
        assert_eq!(setup_calls.load(Ordering::SeqCst), 0);
        assert!(
            lines
                .lock()
                .unwrap()
                .iter()
                .any(|line| line.contains("excluded by tags"))
        );
    }
}
