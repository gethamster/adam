//! Executes one eval's `test(t)` against a target and captures the run
//! (`evals/runner/execute-task.ts`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_client::Client;
use adam_protocol::JsonValue;
use adam_protocol::message::{RuntimeIdentity, StreamEvent, StreamEventBody};

use crate::abort::{EvalSignal, run_until_aborted};
use crate::assertions::collector::AssertionCollector;
use crate::context::{EvalContextDeps, create_eval_context};
use crate::runner::derive_run_facts::create_empty_derived_facts;
use crate::session::EvalSessionStartedEvent;
use crate::session_manager::{EvalSessionManager, EvalSessionManagerInput};
use crate::target::EvalTargetHandle;
use crate::types::{
    AssertionResult, DerivedFacts, Eval, EvalAbort, EvalOutcome, EvalSessionResult,
    EvalSharedContext, EvalTaskResult, EvalTraceContext,
};

const EVAL_TIMEOUT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

type LogSink = Arc<dyn Fn(String) + Send + Sync>;
type SessionStartSink = Arc<dyn Fn(EvalSessionStartedEvent) + Send + Sync>;

/// Options for executing one eval's task.
pub struct ExecuteTaskOptions {
    pub client: Arc<Client>,
    pub evaluation: Eval,
    /// Receives each `t.log` line as it is written (used by `--verbose`).
    pub on_log: Option<LogSink>,
    /// Receives the first trace context observed for each session.
    pub on_session_start: Option<SessionStartSink>,
    pub target: EvalTargetHandle,
    pub timeout_ms: Option<u64>,
    /// The run-wide config's `setup` return value, exposed to the eval body's `t.context::<T>()`.
    pub shared_context: Option<EvalSharedContext>,
}

/// Task result plus the assertions the eval's `test(t)` recorded.
///
/// `error` is set when the test body failed (a failed `expect_ok()`, a bespoke error); the
/// partial run is still captured so recorded assertions report.
pub struct ExecuteTaskResult {
    pub result: EvalTaskResult,
    pub assertions: Vec<AssertionResult>,
    pub error: Option<String>,
    pub skip_reason: Option<String>,
}

/// Drives the session(s), captures the run, then finalizes the recorded assertions against the
/// completed task result.
pub async fn execute_task(options: ExecuteTaskOptions) -> ExecuteTaskResult {
    let ExecuteTaskOptions {
        client,
        evaluation,
        target,
        timeout_ms,
        shared_context,
        ..
    } = options;
    let signal = match timeout_ms {
        Some(ms) => EvalSignal::timeout(Duration::from_millis(ms)),
        None => EvalSignal::never(),
    };
    let collector = AssertionCollector::new();
    let manager = EvalSessionManager::new(EvalSessionManagerInput {
        client,
        collector: Some(Arc::clone(&collector)),
        on_session_start: options.on_session_start,
        signal: signal.clone(),
    });
    let target_for_run = target.scoped(manager.clone());

    let logs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let log_sink = Arc::clone(&logs);
    let on_log = options.on_log.clone();
    let context = create_eval_context(EvalContextDeps {
        manager: manager.clone(),
        collector: Arc::clone(&collector),
        target: target_for_run,
        signal: signal.clone(),
        judge: evaluation.judge.clone(),
        shared_context,
        log: Arc::new(move |message: String| {
            log_sink
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(message.clone());
            if let Some(on_log) = &on_log {
                on_log(message);
            }
        }),
    });

    let mut error: Option<String> = None;
    let mut skip_reason: Option<String> = None;
    let test = (evaluation.test)(context);
    match run_until_aborted(test, &signal).await {
        None => {
            error = Some(format!(
                "Eval timed out after {}ms.",
                timeout_ms.unwrap_or_default()
            ));
        }
        Some(Ok(())) => {}
        Some(Err(EvalAbort::Skipped(reason))) => skip_reason = Some(reason),
        Some(Err(EvalAbort::RequirementFailed)) => {}
        Some(Err(EvalAbort::Failed(message))) => error = Some(message),
    }

    // Once the eval deadline has fired, everything left (session resets, pending judge calls)
    // runs under the separate cleanup deadline so the timed-out eval still settles.
    let mut finalize_deadline = signal.clone();
    if timeout_ms.is_some() && signal.aborted() {
        let cleanup_signal = EvalSignal::timeout(EVAL_TIMEOUT_CLEANUP_TIMEOUT);
        finalize_deadline = cleanup_signal.clone();
        let cleanup_errors: Vec<String> = manager
            .cleanup(&cleanup_signal)
            .await
            .into_iter()
            .filter_map(Result::err)
            .collect();
        if !cleanup_errors.is_empty() {
            let detail = format!("Eval timeout cleanup failed: {}", cleanup_errors.join("; "));
            error = Some(match error {
                None => detail,
                Some(existing) => format!("{existing}\n{detail}"),
            });
        }
    }

    let last = manager.last_turn_session();
    let result = build_task_result(
        logs.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        manager.snapshots(),
        last.as_ref()
            .map(|session| LastTurnView {
                data: session.last_turn_output(),
                message: session.last_turn_message(),
                status: session.last_turn_status(),
            })
            .unwrap_or_default(),
    );
    let assertions = collector.finalize_within(&result, &finalize_deadline).await;

    ExecuteTaskResult {
        result,
        assertions,
        error,
        skip_reason,
    }
}

#[derive(Default)]
struct LastTurnView {
    data: Option<JsonValue>,
    message: Option<String>,
    status: Option<EvalOutcome>,
}

fn build_task_result(
    logs: Vec<String>,
    sessions: Vec<EvalSessionResult>,
    turn: LastTurnView,
) -> EvalTaskResult {
    let events: Vec<StreamEvent> = sessions
        .iter()
        .flat_map(|session| session.events.iter().cloned())
        .collect();
    let final_message = turn.message.clone();
    EvalTaskResult {
        output: turn.data.unwrap_or(match &final_message {
            None => JsonValue::Null,
            Some(message) => JsonValue::String(message.clone()),
        }),
        final_message,
        session_id: select_primary_session_id(&sessions),
        status: turn.status.unwrap_or(EvalOutcome::Completed),
        runtime_identity: extract_runtime_identity(&events),
        trace_contexts: collect_trace_contexts(&sessions),
        derived: combine_derived_facts(&sessions),
        events,
        logs,
        sessions,
    }
}

fn collect_trace_contexts(sessions: &[EvalSessionResult]) -> Vec<EvalTraceContext> {
    sessions
        .iter()
        .flat_map(|session| {
            let session_id = session.session_id.clone();
            session
                .trace_contexts
                .iter()
                .filter_map(move |trace| {
                    session_id.as_ref().map(|session_id| EvalTraceContext {
                        trace_id: trace.trace_id.clone(),
                        span_id: trace.span_id.clone(),
                        trace_flags: trace.trace_flags,
                        primary: session.primary,
                        session_id: session_id.clone(),
                    })
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn combine_derived_facts(sessions: &[EvalSessionResult]) -> DerivedFacts {
    if sessions.is_empty() {
        return create_empty_derived_facts();
    }
    let tool_calls: Vec<_> = sessions
        .iter()
        .flat_map(|session| session.derived.tool_calls.iter().cloned())
        .collect();
    let subagent_calls: Vec<_> = sessions
        .iter()
        .flat_map(|session| session.derived.subagent_calls.iter().cloned())
        .collect();
    let input_requests: Vec<_> = sessions
        .iter()
        .flat_map(|session| session.derived.input_requests.iter().cloned())
        .collect();
    DerivedFacts {
        tool_call_count: tool_calls.len(),
        subagent_call_count: subagent_calls.len(),
        tool_calls,
        subagent_calls,
        input_requests,
        parked: sessions.iter().any(|session| session.derived.parked),
        message_count: sessions
            .iter()
            .map(|session| session.derived.message_count)
            .sum(),
        reasoning_block_count: sessions
            .iter()
            .map(|session| session.derived.reasoning_block_count)
            .sum(),
        failure_code: sessions
            .iter()
            .find_map(|session| session.derived.failure_code.clone()),
    }
}

fn select_primary_session_id(sessions: &[EvalSessionResult]) -> Option<String> {
    sessions
        .iter()
        .find(|session| session.primary)
        .or_else(|| sessions.first())
        .and_then(|session| session.session_id.clone())
}

/// Extracts the runtime identity from the first `session.started` event that carries one.
fn extract_runtime_identity(events: &[StreamEvent]) -> Option<RuntimeIdentity> {
    events.iter().find_map(|event| match &event.body {
        StreamEventBody::SessionStarted(data) => data.runtime.clone(),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::testing::*;
    use crate::testing::{scripted_client, scripted_turn_transport};
    use crate::types::{EvalDefinition, EvalInput, TargetCapabilities, TargetKind};
    use adam_client::transport::ScriptedTransport;
    use adam_protocol::user_content::UserContent;
    use futures::future::BoxFuture;

    fn eval_with(
        test: impl Fn(crate::context::EvalContext) -> BoxFuture<'static, Result<(), EvalAbort>>
        + Send
        + Sync
        + 'static,
    ) -> Eval {
        Eval {
            id: "unit".into(),
            definition: EvalDefinition {
                input: EvalInput::new(Arc::new(test)),
            },
        }
    }

    fn target(client: Arc<Client>) -> EvalTargetHandle {
        crate::target::create_eval_target_handle(
            client,
            TargetKind::Local,
            "http://eval.test",
            TargetCapabilities { dev_routes: true },
        )
    }

    async fn run(transport: Arc<ScriptedTransport>, evaluation: Eval) -> ExecuteTaskResult {
        let client = Arc::new(scripted_client(transport));
        execute_task(ExecuteTaskOptions {
            client: Arc::clone(&client),
            evaluation,
            on_log: None,
            on_session_start: None,
            target: target(client),
            timeout_ms: None,
            shared_context: None,
        })
        .await
    }

    fn happy_turn() -> Arc<ScriptedTransport> {
        scripted_turn_transport(
            "session-1",
            vec![
                session_started(),
                turn_started(0),
                message_received("hi"),
                actions_requested_tool("c1", "get_weather", serde_json::json!({ "city": "Paris" })),
                action_result_tool("c1", "get_weather", serde_json::json!({ "c": 21 })),
                message_completed("21C in Paris"),
                turn_completed(0),
                session_waiting(),
            ],
        )
    }

    #[tokio::test]
    async fn captures_the_run_and_finalizes_its_assertions() {
        use crate::assertions::EvalAssertions;
        let outcome = run(
            happy_turn(),
            eval_with(|t| {
                Box::pin(async move {
                    let turn = t.send_text("hi").await?;
                    turn.expect_ok()?;
                    t.called_tool("get_weather", Default::default());
                    t.message_includes("Paris");
                    Ok(())
                })
            }),
        )
        .await;

        assert!(outcome.error.is_none(), "{:?}", outcome.error);
        assert_eq!(
            outcome.result.final_message.as_deref(),
            Some("21C in Paris")
        );
        // A turn that completed and left the session idle is completed, not waiting on input.
        assert_eq!(outcome.result.status, EvalOutcome::Completed);
        assert_eq!(outcome.result.derived.tool_call_count, 1);
        assert_eq!(outcome.result.session_id.as_deref(), Some("session-1"));
        assert_eq!(outcome.assertions.len(), 2);
        assert!(outcome.assertions.iter().all(|a| a.passed));
    }

    #[tokio::test]
    async fn a_failing_test_body_records_the_error_and_keeps_the_partial_run() {
        use crate::assertions::EvalAssertions;
        let outcome = run(
            happy_turn(),
            eval_with(|t| {
                Box::pin(async move {
                    t.send_text("hi").await?;
                    t.succeeded();
                    Err(EvalAbort::failed("bespoke failure"))
                })
            }),
        )
        .await;
        assert_eq!(outcome.error.as_deref(), Some("bespoke failure"));
        assert_eq!(outcome.assertions.len(), 1);
        assert!(!outcome.result.events.is_empty());
    }

    #[tokio::test]
    async fn a_skip_records_its_reason_and_no_error() {
        let outcome = run(
            Arc::new(ScriptedTransport::empty()),
            eval_with(|t| Box::pin(async move { Err(t.skip("no credentials")) })),
        )
        .await;
        assert_eq!(outcome.skip_reason.as_deref(), Some("no credentials"));
        assert!(outcome.error.is_none());
    }

    #[tokio::test]
    async fn a_failed_requirement_stops_the_body_without_an_execution_error() {
        let outcome = run(
            happy_turn(),
            eval_with(|t| {
                Box::pin(async move {
                    let turn = t.send_text("hi").await?;
                    turn.require_tool_call("missing_tool", Default::default())?;
                    unreachable!("the requirement aborts the body")
                })
            }),
        )
        .await;
        assert!(outcome.error.is_none());
        assert_eq!(outcome.assertions.len(), 1);
        assert_eq!(outcome.assertions[0].name, "requireToolCall");
        assert!(!outcome.assertions[0].passed);
    }

    #[tokio::test]
    async fn logs_are_captured_and_forwarded() {
        let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        let client = Arc::new(scripted_client(Arc::new(ScriptedTransport::empty())));
        let outcome = execute_task(ExecuteTaskOptions {
            client: Arc::clone(&client),
            evaluation: eval_with(|t| {
                Box::pin(async move {
                    t.log("first");
                    t.log("second");
                    Ok(())
                })
            }),
            on_log: Some(Arc::new(move |line| {
                sink.lock().unwrap().push(line);
            })),
            on_session_start: None,
            target: target(client),
            timeout_ms: None,
            shared_context: None,
        })
        .await;
        assert_eq!(outcome.result.logs, ["first", "second"]);
        assert_eq!(seen.lock().unwrap().as_slice(), ["first", "second"]);
    }

    #[tokio::test]
    async fn an_eval_that_never_sends_produces_an_empty_result() {
        let outcome = run(
            Arc::new(ScriptedTransport::empty()),
            eval_with(|_| Box::pin(async { Ok(()) })),
        )
        .await;
        assert_eq!(outcome.result.status, EvalOutcome::Completed);
        assert_eq!(outcome.result.output, JsonValue::Null);
        assert!(outcome.result.sessions.is_empty());
        assert_eq!(outcome.result.derived.tool_call_count, 0);
    }

    #[tokio::test]
    async fn the_structured_result_becomes_the_output() {
        let transport = scripted_turn_transport(
            "session-1",
            vec![
                turn_started(0),
                result_completed(serde_json::json!({ "c": 21 })),
                message_completed("done"),
                turn_completed(0),
                session_waiting(),
            ],
        );
        let outcome = run(
            transport,
            eval_with(|t| {
                Box::pin(async move {
                    t.send(UserContent::Text("hi".into()), Default::default())
                        .await?;
                    Ok(())
                })
            }),
        )
        .await;
        assert_eq!(outcome.result.output, serde_json::json!({ "c": 21 }));
        assert_eq!(outcome.result.final_message.as_deref(), Some("done"));
    }

    #[tokio::test]
    async fn a_timeout_aborts_the_body_and_reports_it() {
        let client = Arc::new(scripted_client(Arc::new(ScriptedTransport::empty())));
        let outcome = execute_task(ExecuteTaskOptions {
            client: Arc::clone(&client),
            evaluation: eval_with(|t| {
                Box::pin(async move {
                    t.sleep(Some(60_000)).await?;
                    Ok(())
                })
            }),
            on_log: None,
            on_session_start: None,
            target: target(client),
            timeout_ms: Some(20),
            shared_context: None,
        })
        .await;
        assert!(
            outcome.error.as_deref().unwrap().contains("timed out"),
            "{:?}",
            outcome.error
        );
    }

    /// A server that accepts every request and then never answers: the stream never yields a
    /// turn and every body stays pending. It also ignores the request's cancel signal, which is
    /// the worst case the eval deadline has to survive (a provider that ignores cancellation).
    struct NeverAnsweringTransport {
        requests: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl adam_client::transport::HttpTransport for NeverAnsweringTransport {
        async fn send(
            &self,
            request: adam_client::transport::TransportRequest,
        ) -> Result<adam_client::transport::TransportResponse, adam_client::transport::TransportError>
        {
            self.requests.lock().unwrap().push(request.url.clone());
            if request.url.contains("/end") {
                // The cleanup reset request never completes either.
                return std::future::pending().await;
            }
            Ok(adam_client::transport::TransportResponse {
                status: 200,
                headers: vec![
                    ("content-type".into(), "application/x-ndjson".into()),
                    (
                        adam_protocol::message::EVE_STREAM_VERSION_HEADER.into(),
                        adam_protocol::stream_version::MessageStreamVersion::CURRENT
                            .as_str()
                            .into(),
                    ),
                ],
                body: Box::pin(futures::stream::pending()),
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_timeout_fires_while_the_body_awaits_a_turn_that_never_arrives() {
        let transport = Arc::new(NeverAnsweringTransport {
            requests: Mutex::new(Vec::new()),
        });
        let client = Arc::new(scripted_client(transport.clone()));
        let watched: Arc<Mutex<Option<crate::session::EvalLiveTurn>>> = Arc::new(Mutex::new(None));
        let slot = Arc::clone(&watched);
        let run = execute_task(ExecuteTaskOptions {
            client: Arc::clone(&client),
            evaluation: eval_with(move |t| {
                let slot = Arc::clone(&slot);
                Box::pin(async move {
                    let live = t.target().watch_turn("session-hung", Some(0))?;
                    *slot.lock().unwrap() = Some(live.clone());
                    live.wait_for_event("turn.started", None).await?;
                    live.result().await?;
                    Ok(())
                })
            }),
            on_log: None,
            on_session_start: None,
            target: target(client),
            timeout_ms: Some(50),
            shared_context: None,
        });
        let outcome = tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .expect("the eval deadline bounds the whole task, cleanup included");
        let error = outcome.error.expect("a timed-out eval reports an error");
        assert!(error.starts_with("Eval timed out after 50ms."), "{error}");
        assert!(
            error.contains("Eval timeout cleanup failed"),
            "the hung reset is reported, not awaited: {error}"
        );
        let requests = transport.requests.lock().unwrap().clone();
        assert!(
            requests.iter().any(|url| url.contains("/end")),
            "cleanup retires the watched session: {requests:?}"
        );
        // The stream follow loop the body started is torn down at the deadline too, rather than
        // following a turn that never arrives for the rest of the process.
        let live = watched
            .lock()
            .unwrap()
            .take()
            .expect("the body watched a turn");
        let settled = tokio::time::timeout(Duration::from_secs(1), live.result())
            .await
            .expect("the follow loop stops at the eval deadline");
        assert!(settled.is_err());
    }
}
