//! Bounded model-call batching inside one durable step (`execution/model-call-batching.ts`).
//!
//! `modelCallsPerStep` lets one durable step run several harness model calls before committing,
//! trading replay granularity for fewer journal writes. The batch stops the moment the step
//! result needs the workflow body (park, done, background tasks, coordination, steering).
//!
//! `execution/model-call-batching.test.ts`'s one case, "checkpoints a completed tool result
//! instead of starting another model call with pending steering", is ported in this module's
//! tests.

use adam_definitions::context::CancelToken;
use adam_harness::session_limit_enforcement::{AllowanceTopUpPhase, read_allowance_top_up};
use adam_harness::types::{HarnessSession, StepInput, StepNext, StepResult};

use crate::error::SessionResult;
use crate::session::pending_turn_state::derive_pending_state;

/// One invocation of the harness inside a batch.
pub struct ModelCallBatchStep {
    pub first_call: bool,
    pub session: HarnessSession,
    pub step_input: Option<StepInput>,
}

/// Runs harness steps until one of them must reach the workflow body.
pub async fn run_model_call_batch<F, Fut>(
    steering: Option<&CancelToken>,
    initial_input: Option<StepInput>,
    initial_session: HarnessSession,
    model_calls_per_step: u32,
    run_step: F,
) -> SessionResult<StepResult>
where
    F: Fn(ModelCallBatchStep) -> Fut,
    Fut: Future<Output = SessionResult<StepResult>>,
{
    let mut session = initial_session;
    let mut step_input = initial_input;
    let mut completed_model_calls: u32 = 0;
    loop {
        let result = run_step(ModelCallBatchStep {
            first_call: completed_model_calls == 0,
            session: session.clone(),
            step_input: step_input.clone(),
        })
        .await?;
        completed_model_calls += 1;
        if steering.is_some_and(CancelToken::is_cancelled)
            || result.steered
            || !should_run_another_model_call(completed_model_calls, model_calls_per_step, &result)
        {
            return Ok(result);
        }
        session = result.session;
        step_input = None;
    }
}

fn should_run_another_model_call(
    completed_model_calls: u32,
    model_calls_per_step: u32,
    result: &StepResult,
) -> bool {
    if completed_model_calls >= model_calls_per_step
        || !matches!(result.next, StepNext::Continue)
        || result.background_task_session.is_some()
        || result.background_tasks.is_some()
        || read_allowance_top_up(&result.session)
            .is_some_and(|top_up| top_up.phase == AllowanceTopUpPhase::Requested)
    {
        return false;
    }
    let pending = derive_pending_state(&result.session);
    !pending.has_pending_authorization
        && !pending.has_pending_input_batch
        && pending
            .pending_coordination_call_ids
            .as_ref()
            .is_none_or(|ids| ids.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{ModelMessage, ToolContentPart, ToolResultOutput};
    use std::sync::atomic::{AtomicU32, Ordering};

    fn session() -> HarnessSession {
        HarnessSession {
            session_id: "sess_1".into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn runs_up_to_model_calls_per_step_model_calls() {
        let calls = AtomicU32::new(0);
        let result = run_model_call_batch(None, None, session(), 3, |input| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(StepResult::new(StepNext::Continue, input.session)) }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(result.next.is_continue());
    }

    #[tokio::test]
    async fn stops_at_a_park() {
        let calls = AtomicU32::new(0);
        run_model_call_batch(None, None, session(), 5, |input| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(StepResult::park(input.session)) }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn stops_when_steering_was_signalled() {
        let steering = CancelToken::new();
        steering.cancel();
        let calls = AtomicU32::new(0);
        run_model_call_batch(Some(&steering), None, session(), 5, |input| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(StepResult::new(StepNext::Continue, input.session)) }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// Port of eve's "checkpoints a completed tool result instead of starting another model
    /// call with pending steering": steering aborts *during* the one call in flight, so the
    /// batch must stop and hand back that step's result without looping again.
    #[tokio::test]
    async fn checkpoints_a_completed_tool_result_instead_of_starting_another_model_call_with_pending_steering()
     {
        let steering = CancelToken::new();
        let calls = AtomicU32::new(0);
        let completed_session = HarnessSession {
            history: vec![ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: "saved".into(),
                    tool_name: "save".into(),
                    output: ToolResultOutput::Text {
                        value: "saved once".into(),
                    },
                    provider_options: None,
                }],
                provider_options: None,
            }],
            ..session()
        };
        let result = run_model_call_batch(Some(&steering), None, session(), 4, |input| {
            calls.fetch_add(1, Ordering::SeqCst);
            steering.cancel();
            let session = completed_session.clone();
            async move {
                let _ = input;
                Ok(StepResult::new(StepNext::Continue, session))
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.session, completed_session);
    }

    #[tokio::test]
    async fn only_the_first_call_receives_the_step_input() {
        let seen = std::sync::Mutex::new(Vec::new());
        run_model_call_batch(
            None,
            Some(StepInput {
                message: Some(adam_protocol::UserContent::text("hi")),
                ..Default::default()
            }),
            session(),
            2,
            |input| {
                seen.lock().unwrap().push(input.step_input.is_some());
                async move { Ok(StepResult::new(StepNext::Continue, input.session)) }
            },
        )
        .await
        .unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![true, false]);
    }
}
