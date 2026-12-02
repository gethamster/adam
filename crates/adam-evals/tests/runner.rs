//! End-to-end runner test: an in-crate eval executed against a fake HTTP target, with console
//! and JUnit output snapshots.
//!
//! This is the Rust counterpart of eve's `evals/cli/eval-json-report.scenario.test.ts` and
//! `runner/run-evals.test.ts`: instead of booting a dev server it drives the runner against
//! `adam-client`'s scripted transport, which replays a recorded NDJSON stream for the turn.

use std::sync::{Arc, Mutex};

use adam_client::transport::{ScriptedResponse, ScriptedTransport};
use adam_evals::assertions::EvalAssertions;
use adam_evals::conformance::testing::*;
use adam_evals::r#match::ToolCallMatchOptions;
use adam_evals::runner::reporters::types::EvalReporter;
use adam_evals::runner::reporters::{console_to_buffer, render_junit};
use adam_evals::runner::run_evals::{RunEvalsOptions, run_evals};
use adam_evals::target::create_eval_target_handle;
use adam_evals::testing::{
    SCRIPTED_DELIVERY_ID, accepted_response, scripted_client, stream_response_for,
};
use adam_evals::types::{
    EvalAbort, EvalConfigInput, EvalDefinition, EvalInput, EvalOutcome, EvalRunSummary,
    EvalVerdict, TargetCapabilities, TargetKind,
};
use adam_evals::{Eval, EvalContext, define_eval_config};
use futures::future::BoxFuture;

/// The turn the fake target replays: one tool call, one assistant message, then a park.
fn scripted_turn() -> Vec<adam_protocol::message::StreamEvent> {
    vec![
        session_started(),
        turn_started(0),
        message_received("What is the weather in Paris?"),
        actions_requested_tool(
            "call-1",
            "get_weather",
            serde_json::json!({ "city": "Paris" }),
        ),
        action_result_tool(
            "call-1",
            "get_weather",
            serde_json::json!({ "celsius": 21 }),
        ),
        message_completed("It is 21C in Paris."),
        turn_completed(0),
        session_waiting(),
    ]
}

/// A transport that answers every turn POST with `202` and every stream GET with the same turn.
fn fake_target_transport() -> Arc<ScriptedTransport> {
    Arc::new(ScriptedTransport::with_handler(
        |request| -> ScriptedResponse {
            if request.url.contains("/stream") {
                stream_response_for(&scripted_turn(), SCRIPTED_DELIVERY_ID)
            } else {
                accepted_response("session-eval-1", SCRIPTED_DELIVERY_ID)
            }
        },
    ))
}

fn eval_with(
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

/// The eval under test: it drives one turn and records the assertion vocabulary.
fn weather_eval() -> Eval {
    eval_with("weather", |t| {
        Box::pin(async move {
            let turn = t.send_text("What is the weather in Paris?").await?;
            turn.expect_ok()?;

            let call = turn.require_tool_call("get_weather", ToolCallMatchOptions::default())?;
            assert_eq!(call.input["city"], serde_json::json!("Paris"));

            t.called_tool(
                "get_weather",
                ToolCallMatchOptions::default().input(serde_json::json!({ "city": "Paris" })),
            );
            t.not_called_tool("send_email");
            t.message_includes("21C");
            t.max_tool_calls(2);
            t.no_failed_actions();
            t.succeeded();
            turn.session.transcript();
            Ok(())
        })
    })
}

/// An eval that fails a gate, so the reports carry a failure too.
fn failing_eval() -> Eval {
    eval_with("weather-missing", |t| {
        Box::pin(async move {
            t.send_text("What is the weather in Paris?").await?;
            t.called_tool("send_email", ToolCallMatchOptions::default());
            Ok(())
        })
    })
}

async fn run(evaluations: Vec<Eval>) -> (EvalRunSummary, Vec<String>) {
    let client = Arc::new(scripted_client(fake_target_transport()));
    let target = create_eval_target_handle(
        Arc::clone(&client),
        TargetKind::Local,
        "http://eval.test",
        TargetCapabilities { dev_routes: true },
    );
    let console_lines = Arc::new(Mutex::new(Vec::new()));
    let mut options = RunEvalsOptions::new(
        evaluations,
        define_eval_config(EvalConfigInput::default()).expect("a valid eval config"),
        target,
        client,
        std::env::temp_dir(),
    );
    options.reporters =
        vec![console_to_buffer(Arc::clone(&console_lines)) as Arc<dyn EvalReporter>];
    options.max_concurrency = Some(1);
    options.write_artifacts = false;

    let summary = run_evals(options).await.expect("the run completes");
    let lines = console_lines.lock().unwrap().clone();
    (summary, lines)
}

/// Replaces the wall-clock duration line so the snapshot is stable.
fn stable(lines: &[String]) -> String {
    lines
        .iter()
        .map(|line| {
            if line.starts_with("Completed in ") {
                "Completed in <duration>".to_string()
            } else {
                line.clone()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn runs_an_eval_against_a_fake_http_target() {
    let (summary, _) = run(vec![weather_eval()]).await;

    assert_eq!(summary.passed, 1, "{:#?}", summary.results[0].assertions);
    assert_eq!(summary.failed, 0);
    let result = &summary.results[0];
    assert_eq!(result.verdict, EvalVerdict::Passed);
    assert_eq!(result.error, None);
    assert_eq!(
        result.result.final_message.as_deref(),
        Some("It is 21C in Paris.")
    );
    assert_eq!(result.result.session_id.as_deref(), Some("session-eval-1"));
    assert_eq!(result.result.derived.tool_call_count, 1);
    // `parked` means "ended on an unanswered HITL request", not merely "the session is waiting
    // for the next user message" — this turn settled on `session.waiting` with nothing pending,
    // so its status is completed: `waiting` is reserved for pending input or work.
    assert_eq!(result.result.status, EvalOutcome::Completed);
    assert!(!result.result.derived.parked);

    // Every recorded assertion, in record order: the `require_tool_call` outcome first, then
    // the scoped assertions the body declared.
    assert_eq!(
        result
            .assertions
            .iter()
            .map(|assertion| assertion.name.as_str())
            .collect::<Vec<_>>(),
        [
            "requireToolCall",
            "calledTool(get_weather)",
            "notCalledTool(send_email)",
            "messageIncludes(21C)",
            "maxToolCalls(2)",
            "noFailedActions",
            "succeeded",
        ]
    );
    assert!(result.assertions.iter().all(|assertion| assertion.passed));
}

#[tokio::test]
async fn produces_the_console_output_snapshot() {
    let (_, lines) = run(vec![weather_eval(), failing_eval()]).await;
    insta::assert_snapshot!("console", stable(&lines));
}

#[tokio::test]
async fn produces_the_junit_output_snapshot() {
    let (summary, _) = run(vec![weather_eval(), failing_eval()]).await;
    // JUnit embeds per-case durations; normalize them the way the console duration is.
    let times = regex::Regex::new(r#"time="[0-9.]+""#).expect("a valid pattern");
    let xml = times
        .replace_all(
            &render_junit(&summary, Some("adam evals")),
            r#"time="0.000""#,
        )
        .into_owned();

    insta::assert_snapshot!("junit", xml);
}

#[tokio::test]
async fn a_failing_gate_fails_the_run_without_an_execution_error() {
    let (summary, _) = run(vec![failing_eval()]).await;
    assert_eq!(summary.failed, 1);
    assert_eq!(summary.errored, 0);
    assert_eq!(summary.results[0].verdict, EvalVerdict::Failed);
    assert!(!summary.results[0].assertions[0].passed);
    assert!(
        summary.results[0].assertions[0]
            .message
            .as_deref()
            .unwrap()
            .contains("observed tools: [get_weather]")
    );
}

#[tokio::test]
async fn the_captured_stream_conforms_to_its_own_golden() {
    use adam_evals::conformance::{ConformanceOptions, compare_to_golden};

    let (summary, _) = run(vec![weather_eval()]).await;
    // The golden is what the target served, delivery tags and all.
    let golden = to_ndjson(&adam_evals::testing::with_delivery_id(
        &scripted_turn(),
        SCRIPTED_DELIVERY_ID,
    ));
    let report = compare_to_golden(
        &summary.results[0].result.events,
        &golden,
        &ConformanceOptions::default(),
    )
    .expect("the golden parses");
    assert!(report.conforms(), "{}", report.render());
}
