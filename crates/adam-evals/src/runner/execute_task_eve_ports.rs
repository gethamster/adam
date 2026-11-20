//! 1:1 ports of eve's `evals/runner/execute-task.test.ts` timeout, cleanup and sleep cases.
//!
//! eve stubs `fetch` and spies on `ClientSession.prototype.reset`; adam's client takes an
//! [`HttpTransport`], so [`CleanupTransport`] answers the session-create and reset routes and
//! records every URL it was asked for. Streams it opens never yield, so a watched turn stays
//! pending until the eval deadline.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_client::transport::{
    HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};
use adam_client::types::CreateSessionOptions;
use bytes::Bytes;

use crate::runner::execute_task::{ExecuteTaskOptions, ExecuteTaskResult, execute_task};
use crate::testing::scripted_client;
use crate::types::{
    EvalAbort, EvalDefinition, EvalInput, EvalOutcome, TargetCapabilities, TargetKind,
};

struct CleanupTransport {
    requests: Mutex<Vec<(Method, String)>>,
    reset_status: u16,
}

impl CleanupTransport {
    fn new(reset_status: u16) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            reset_status,
        })
    }

    fn resets(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, url)| url.contains("/end"))
            .map(|(_, url)| url.clone())
            .collect()
    }
}

fn json(status: u16, body: serde_json::Value) -> TransportResponse {
    TransportResponse {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: Box::pin(futures::stream::iter([Ok::<Bytes, TransportError>(
            Bytes::from(body.to_string()),
        )])),
    }
}

#[async_trait::async_trait]
impl HttpTransport for CleanupTransport {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        self.requests
            .lock()
            .unwrap()
            .push((request.method, request.url.clone()));
        if request.url.contains("/end") {
            return Ok(if self.reset_status == 200 {
                json(
                    200,
                    serde_json::json!({ "ok": true, "previousSessionId": "idle-session", "status": "reset" }),
                )
            } else {
                json(
                    self.reset_status,
                    serde_json::json!({ "error": "cleanup exploded" }),
                )
            });
        }
        if request.method == Method::Post {
            return Ok(json(
                202,
                serde_json::json!({ "sessionId": "idle-session" }),
            ));
        }
        Ok(TransportResponse {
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

fn eval_with(
    test: impl Fn(
        crate::context::EvalContext,
    ) -> futures::future::BoxFuture<'static, Result<(), EvalAbort>>
    + Send
    + Sync
    + 'static,
) -> crate::types::Eval {
    crate::types::Eval {
        id: "test-eval".into(),
        definition: EvalDefinition {
            input: EvalInput::new(Arc::new(test)),
        },
    }
}

async fn run(
    transport: Arc<CleanupTransport>,
    evaluation: crate::types::Eval,
    timeout_ms: Option<u64>,
) -> ExecuteTaskResult {
    let client = Arc::new(scripted_client(transport));
    let target = crate::target::create_eval_target_handle(
        Arc::clone(&client),
        TargetKind::Local,
        "https://eve.test",
        TargetCapabilities { dev_routes: true },
    );
    execute_task(ExecuteTaskOptions {
        client,
        evaluation,
        on_log: None,
        on_session_start: None,
        target,
        timeout_ms,
        shared_context: None,
    })
    .await
}

fn timed_out(outcome: &ExecuteTaskResult) -> bool {
    outcome
        .error
        .as_deref()
        .is_some_and(|error| error.to_lowercase().contains("timed out"))
}

#[tokio::test]
async fn cleans_up_a_prewarmed_session_when_the_eval_times_out_before_sending() {
    let transport = CleanupTransport::new(200);
    let outcome = run(
        transport.clone(),
        eval_with(|t| {
            Box::pin(async move {
                t.session(CreateSessionOptions::default()).await?;
                std::future::pending::<()>().await;
                Ok(())
            })
        }),
        Some(50),
    )
    .await;
    assert!(timed_out(&outcome), "{:?}", outcome.error);
    let resets = transport.resets();
    assert_eq!(resets.len(), 1, "{resets:?}");
    assert!(resets[0].contains("idle-session"), "{resets:?}");
}

#[tokio::test]
async fn settles_when_an_eval_ignores_its_timeout_signal() {
    let outcome = run(
        CleanupTransport::new(200),
        eval_with(|_| Box::pin(std::future::pending())),
        Some(1),
    )
    .await;
    assert!(timed_out(&outcome), "{:?}", outcome.error);
}

#[tokio::test]
async fn resets_each_distinct_known_session_after_a_configured_timeout() {
    let transport = CleanupTransport::new(200);
    let outcome = run(
        transport.clone(),
        eval_with(|t| {
            Box::pin(async move {
                t.target().watch_turn("shared-root", None)?;
                t.target().watch_turn("shared-root", None)?;
                t.target().watch_turn("other-root", None)?;
                std::future::pending::<()>().await;
                Ok(())
            })
        }),
        Some(1),
    )
    .await;
    assert!(timed_out(&outcome), "{:?}", outcome.error);
    let resets = transport.resets();
    assert_eq!(resets.len(), 2, "{resets:?}");
    assert!(resets[0].contains("shared-root"), "{resets:?}");
    assert!(resets[1].contains("other-root"), "{resets:?}");
}

#[tokio::test]
async fn does_not_run_timeout_cleanup_for_an_ordinary_eval_failure() {
    let transport = CleanupTransport::new(200);
    let outcome = run(
        transport.clone(),
        eval_with(|t| {
            Box::pin(async move {
                t.target().watch_turn("known-root", None)?;
                Err(EvalAbort::Failed("eval failed".into()))
            })
        }),
        Some(1_000),
    )
    .await;
    assert_eq!(outcome.error.as_deref(), Some("eval failed"));
    assert!(transport.resets().is_empty());
}

#[tokio::test]
async fn preserves_the_timeout_verdict_and_appends_cleanup_failures() {
    let transport = CleanupTransport::new(500);
    let outcome = run(
        transport,
        eval_with(|t| {
            Box::pin(async move {
                t.target().watch_turn("known-root", None)?;
                std::future::pending::<()>().await;
                Ok(())
            })
        }),
        Some(1),
    )
    .await;
    assert!(timed_out(&outcome), "{:?}", outcome.error);
    let error = outcome.error.unwrap();
    assert!(error.contains("Eval timeout cleanup failed:"), "{error}");
    assert!(error.contains("cleanup exploded"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn exposes_a_sleep_helper_with_a_one_second_default() {
    let started = tokio::time::Instant::now();
    let outcome = run(
        CleanupTransport::new(200),
        eval_with(|t| {
            Box::pin(async move {
                t.sleep(None).await?;
                Ok(())
            })
        }),
        None,
    )
    .await;
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert_eq!(outcome.error, None);
    assert_eq!(outcome.result.status, EvalOutcome::Completed);
}
