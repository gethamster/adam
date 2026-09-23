//! 1:1 port of eve's `execution/tools/workflow/cancel.test.ts` (`cancelWorkflowToolRun`,
//! `settleWorkflowToolRunCancellation`).
//!
//! eve mocks `resumeHook`, `getRun`, `cancelRun`, `getWorld` and `logError` and drives the settle
//! wait with fake timers. adam injects the same calls through
//! [`WorkflowToolRunCancelRuntime`]; the fake's clock only moves when the settle loop sleeps.

use std::sync::atomic::{AtomicI64, Ordering};

use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;
use adam_session::tools::workflow::cancel::{
    WORKFLOW_CANCELLATION_SETTLE_MS, WorkflowToolRunCancelRuntime, cancel_workflow_tool_run,
    settle_workflow_tool_run_cancellation_with,
};
use adam_tasks::workflow_tool_runs::WorkflowToolRunAddress;
use adam_workflow::{RunStatus, WorldError};
use parking_lot::Mutex;
use serde_json::json;

const REASON: &str = "The calling turn was cancelled.";

fn address() -> WorkflowToolRunAddress {
    WorkflowToolRunAddress {
        run_id: "tool-run".into(),
        hook_token: "generated-control-token".into(),
        extra: Default::default(),
    }
}

type Outcome = fn() -> Result<(), WorldError>;

struct FakeRuntime {
    resume: Outcome,
    status: fn() -> Result<RunStatus, WorldError>,
    cancel: Outcome,
    now: AtomicI64,
    resumed: Mutex<Vec<(String, JsonValue)>>,
    /// `(run id, reason, clock at the call)`.
    cancelled: Mutex<Vec<(String, String, i64)>>,
    logged: Mutex<Vec<String>>,
}

impl FakeRuntime {
    fn new() -> Self {
        Self {
            resume: || Ok(()),
            status: || Ok(RunStatus::Completed),
            cancel: || Ok(()),
            now: AtomicI64::new(0),
            resumed: Mutex::default(),
            cancelled: Mutex::default(),
            logged: Mutex::default(),
        }
    }
}

impl WorkflowToolRunCancelRuntime for FakeRuntime {
    fn resume_hook<'a>(
        &'a self,
        token: &'a str,
        payload: JsonValue,
    ) -> BoxFuture<'a, Result<(), WorldError>> {
        self.resumed.lock().push((token.to_string(), payload));
        Box::pin(std::future::ready((self.resume)()))
    }
    fn run_status<'a>(&'a self, _run_id: &'a str) -> BoxFuture<'a, Result<RunStatus, WorldError>> {
        Box::pin(std::future::ready((self.status)()))
    }
    fn cancel_run<'a>(
        &'a self,
        run_id: &'a str,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<(), WorldError>> {
        self.cancelled.lock().push((
            run_id.to_string(),
            reason.to_string(),
            self.now.load(Ordering::SeqCst),
        ));
        Box::pin(std::future::ready((self.cancel)()))
    }
    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }
    fn sleep_ms(&self, ms: u64) -> BoxFuture<'_, ()> {
        self.now.fetch_add(ms as i64, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
    fn log_error(&self, message: &str, _error: &WorldError, _run_id: &str) {
        self.logged.lock().push(message.to_string());
    }
}

#[tokio::test]
async fn lets_a_registered_workflow_cancel_cooperatively() {
    let runtime = FakeRuntime::new();
    cancel_workflow_tool_run(&runtime, &address(), REASON).await;

    assert_eq!(
        *runtime.resumed.lock(),
        vec![(
            "generated-control-token".to_string(),
            json!({ "kind": "cancel", "reason": REASON })
        )]
    );
    assert!(runtime.cancelled.lock().is_empty());
}

#[tokio::test]
async fn allows_slow_cooperative_cleanup_before_escalating_a_stuck_waiting_run() {
    let runtime = FakeRuntime {
        status: || Ok(RunStatus::Running),
        ..FakeRuntime::new()
    };
    cancel_workflow_tool_run(&runtime, &address(), REASON).await;

    let cancelled = runtime.cancelled.lock();
    assert_eq!(cancelled.len(), 1, "{cancelled:?}");
    let (run_id, reason, at) = &cancelled[0];
    assert_eq!(run_id, "tool-run");
    assert_eq!(reason, REASON);
    // Nothing escalated two seconds in; the hard cancel waited out the whole settle window.
    assert!(*at > 2_000);
    assert!(*at >= WORKFLOW_CANCELLATION_SETTLE_MS, "{at}");
}

#[tokio::test]
async fn does_not_mistake_a_status_lookup_failure_for_successful_cancellation() {
    let runtime = FakeRuntime {
        status: || Err(WorldError::Storage("status unavailable".into())),
        ..FakeRuntime::new()
    };
    let error = settle_workflow_tool_run_cancellation_with(&runtime, "tool-run", REASON, true)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("status unavailable"), "{error}");
    assert!(runtime.cancelled.lock().is_empty());
}

#[tokio::test]
async fn cancels_by_run_id_before_the_control_hook_is_registered() {
    let runtime = FakeRuntime {
        resume: || Err(WorldError::HookNotFound("generated-control-token".into())),
        ..FakeRuntime::new()
    };
    cancel_workflow_tool_run(&runtime, &address(), REASON).await;

    assert_eq!(
        *runtime.cancelled.lock(),
        vec![("tool-run".to_string(), REASON.to_string(), 0)]
    );
    assert!(runtime.logged.lock().is_empty());
}

#[tokio::test]
async fn ignores_a_run_that_finishes_before_the_cancellation_fallback() {
    let runtime = FakeRuntime {
        resume: || Err(WorldError::HookNotFound("generated-control-token".into())),
        cancel: || Err(WorldError::EntityConflict("Run already completed".into())),
        ..FakeRuntime::new()
    };
    cancel_workflow_tool_run(&runtime, &address(), REASON).await;

    assert_eq!(runtime.cancelled.lock().len(), 1);
    assert!(runtime.logged.lock().is_empty());
}

#[tokio::test]
async fn falls_back_on_delivery_errors_and_logs_an_unsuccessful_cancellation() {
    let runtime = FakeRuntime {
        resume: || Err(WorldError::Storage("hook delivery unavailable".into())),
        cancel: || Err(WorldError::Storage("run cancellation unavailable".into())),
        ..FakeRuntime::new()
    };
    cancel_workflow_tool_run(&runtime, &address(), REASON).await;

    assert_eq!(
        *runtime.cancelled.lock(),
        vec![("tool-run".to_string(), REASON.to_string(), 0)]
    );
    assert_eq!(runtime.logged.lock().len(), 2);
}
