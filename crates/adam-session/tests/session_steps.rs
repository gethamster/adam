//! 1:1 ports of eve's small session-workflow step tests, run against the real in-memory engine
//! ([`support::World`], one `ManualClock`) instead of eve's `vi.mock`ed workflow runtime:
//!
//! - `execution/session/state-cursor.test.ts` → [`state_cursor`]
//! - `execution/session/timeout-steps.test.ts` → [`timeout_steps`]
//! - `execution/session/timeout-control.test.ts` → [`timeout_control`]
//! - `execution/session/timeout-workflow.test.ts` → [`timeout_workflow`]
//! - `execution/session-inbox/release-step.test.ts` → [`release_step`]
//! - `execution/continuation-conflict-step.test.ts` → [`continuation_conflict_step`]
//! - `execution/session-inbox/resume.test.ts` → [`resume`]
//! - `execution/session-inbox/inbox.test.ts` → [`inbox`] (subset; see the module docs)
//!
//! Where eve asserts on a mocked `resumeHook` / `cancelRun` / `events.create` call, the evidence
//! here is the store's ordered append log ([`support::observed_store::ObservedStore`]): a
//! `hook_received` on the physical inbox token, a `run_cancelled`, a `hook_disposed`. Where eve
//! makes a mock reject, the store's `fail_when` fault fails the matching append instead.

// `WorkflowError` is the engine's own workflow-body error type.
#![allow(clippy::result_large_err)]

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_harness::types::HarnessSession;
use adam_protocol::inbox::session_inbox_hook_token;
use adam_protocol::stable_workflow_names::session_timeout_workflow_id;
use adam_protocol::{JsonObject, JsonValue};
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::session_inbox::SessionInbox;
use adam_workflow::{RunStatus, WorkflowCtx, WorkflowError};
use chrono::{DateTime, TimeZone, Utc};
use serde_json::json;

fn failed(error: impl std::fmt::Display) -> WorkflowError {
    WorkflowError::failed(error.to_string())
}

/// 2026-01-01: every test pins virtual time a month before eve's literal deadline
/// (`2026-02-01T00:00:00.000Z`) so the timer is still in the future when it is armed.
fn world() -> support::World {
    let world = support::World::new();
    world
        .clock
        .set(Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap());
    adam_session::workflow_registry::register_session_workflows(world.engine.registry());
    world
}

fn eve_deadline() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 2, 1, 0, 0, 0).unwrap()
}

/// Starts `body` as run `run_id` on the world, drives it to a terminal state, and returns its
/// outcome.
async fn run_on<F, Fut>(
    world: &support::World,
    run_id: &str,
    body: F,
) -> Result<JsonValue, WorkflowError>
where
    F: Fn(WorkflowCtx) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<JsonValue, WorkflowError>> + Send + 'static,
{
    let handle = support::start_ctx(&world.engine, run_id, body).await;
    world.drive(run_id, 200).await;
    handle.return_value().await
}

/// A run that claims `token` as a session inbox address for `session_id` and returns the first
/// payload delivered to it.
async fn start_inbox_owner(
    world: &support::World,
    run_id: &str,
    session_id: &'static str,
    token: &'static str,
) -> adam_workflow::RunHandle {
    let handle = support::start_ctx(&world.engine, run_id, move |ctx| async move {
        let inbox = SessionInbox::new(ctx, session_id);
        inbox.claim_session_hook(token).await.map_err(failed)?;
        let payload = inbox.next().await.map_err(failed)?;
        Ok(payload.unwrap_or(JsonValue::Null))
    })
    .await;
    let outcome = support::pump(&world.engine, run_id).await;
    assert!(
        matches!(
            outcome,
            adam_workflow::executor::ExecutionOutcome::Parked { .. }
        ),
        "inbox owner should park on its hook, got {outcome:?}"
    );
    handle
}

fn session_state(continuation_token: &str) -> DurableSessionState {
    create_durable_session_state(&HarnessSession {
        session_id: "session-1".into(),
        continuation_token: continuation_token.into(),
        ..Default::default()
    })
}

mod state_cursor {
    //! `execution/session/state-cursor.test.ts`

    use super::*;
    use adam_session::child_session_runtime::SessionStateTransition;
    use adam_session::session::hook_tokens::CONTINUATION_HOOK_TOKENS_KEY_NAME;
    use adam_session::session::state_cursor::SessionStateCursor;

    const STABLE_TOKEN: &str = "eve:session:session-1:inbox";

    fn context(tokens: &[&str]) -> JsonObject {
        let mut context = JsonObject::new();
        context.insert(CONTINUATION_HOOK_TOKENS_KEY_NAME.into(), json!(tokens));
        context
    }

    async fn owner_of(world: &support::World, token: &str) -> Option<String> {
        world
            .engine
            .get_hook_by_token(&session_inbox_hook_token(token))
            .await
            .ok()
            .map(|hook| hook.run_id)
    }

    #[tokio::test]
    async fn claims_every_new_continuation_address_recorded_during_a_step() {
        let world = world();
        let result = run_on(&world, "cursor-owner", |ctx| async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                context(&["channel:initial"]),
                session_state("channel:initial"),
            );
            let next_state = session_state("channel:third");
            cursor
                .apply(&SessionStateTransition {
                    serialized_context: Some(context(&[
                        "channel:initial",
                        "channel:second",
                        "channel:third",
                    ])),
                    session_state: Some(next_state.clone()),
                })
                .await
                .map_err(failed)?;
            assert_eq!(cursor.session_state(), &next_state);
            let claimed = inbox.claimed_tokens();
            inbox.dispose();
            Ok(json!(claimed))
        })
        .await
        .expect("cursor run completes");
        // eve: `claimSessionHooks` called once with the stable inbox plus every recorded alias.
        assert_eq!(
            result,
            json!([
                STABLE_TOKEN,
                "channel:initial",
                "channel:second",
                "channel:third"
            ])
        );
    }

    #[tokio::test]
    async fn claims_the_current_continuation_when_no_address_history_was_recorded() {
        let world = world();
        let handle = support::start_ctx(&world.engine, "cursor-owner", |ctx| async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                session_state(""),
            );
            cursor
                .apply(&SessionStateTransition {
                    serialized_context: None,
                    session_state: Some(session_state("channel:current")),
                })
                .await
                .map_err(failed)?;
            // Park holding the claims so the test can read them from the store.
            inbox.next().await.map_err(failed)?;
            Ok(JsonValue::Null)
        })
        .await;
        support::pump(&world.engine, handle.run_id()).await;
        assert_eq!(
            owner_of(&world, STABLE_TOKEN).await.as_deref(),
            Some("cursor-owner")
        );
        assert_eq!(
            owner_of(&world, "channel:current").await.as_deref(),
            Some("cursor-owner")
        );
    }
}

mod timeout_steps {
    //! `execution/session/timeout-steps.test.ts`

    use super::*;
    use adam_session::session::timeout_steps::{
        cancel_session_timeout, signal_session_timeout, start_session_timeout,
    };
    use adam_session::session::timeout_workflow::SessionTimeoutWorkflowInput;

    const TIMEOUT_TOKEN: &str = "session-1:session-timeout";

    #[tokio::test]
    async fn starts_the_durable_timer_workflow() {
        let world = world();
        let input = SessionTimeoutWorkflowInput {
            deadline: eve_deadline(),
            owner_run_id: "session-1".into(),
            token: TIMEOUT_TOKEN.into(),
        };
        let step_input = input.clone();
        let run_id = run_on(&world, "starter", move |ctx| {
            let input = step_input.clone();
            async move {
                let run_id = start_session_timeout(&ctx, &input).await?;
                Ok(JsonValue::String(run_id))
            }
        })
        .await
        .expect("starter completes");
        // eve: `start(sessionTimeoutWorkflowReference, [input], { deploymentId })` → `{ runId }`.
        let timers = world.runs_of(&session_timeout_workflow_id()).await;
        assert_eq!(timers.len(), 1);
        assert_eq!(JsonValue::String(timers[0].run_id.clone()), run_id);
        assert_eq!(timers[0].input, serde_json::to_value(&input).unwrap());
        assert_eq!(timers[0].deployment_id, "adam-session-tests");
    }

    #[tokio::test]
    async fn signals_the_owning_session_hook() {
        let world = world();
        let owner = start_inbox_owner(&world, "session-1", "session-1", TIMEOUT_TOKEN).await;
        run_on(&world, "timer", |ctx| async move {
            signal_session_timeout(&ctx, "session-1", TIMEOUT_TOKEN).await?;
            Ok(JsonValue::Null)
        })
        .await
        .expect("signal completes");
        let resumes = world
            .store
            .resumes_of(&format!("eve:inbox:v1:{TIMEOUT_TOKEN}"));
        assert_eq!(resumes.len(), 1);
        assert_eq!(
            resumes[0].payload,
            Some(json!({ "kind": "session-timeout", "ownerRunId": "session-1" }))
        );
        world.drive("session-1", 50).await;
        assert_eq!(
            owner.return_value().await.unwrap(),
            json!({ "kind": "session-timeout", "ownerRunId": "session-1" })
        );
    }

    #[tokio::test]
    async fn ignores_a_signal_after_the_owning_session_is_gone() {
        let world = world();
        // No run owns the timeout token: `resumeHook` rejects with `HookNotFoundError`.
        let outcome = run_on(&world, "timer", |ctx| async move {
            signal_session_timeout(&ctx, "session-1", TIMEOUT_TOKEN).await?;
            Ok(JsonValue::Null)
        })
        .await;
        assert_eq!(outcome.expect("signal resolves"), JsonValue::Null);
    }

    #[tokio::test]
    async fn cancels_a_timer_that_is_no_longer_needed() {
        let world = world();
        support::seed_running_run(&world.engine, "timer-run").await;
        run_on(&world, "owner", |ctx| async move {
            cancel_session_timeout(&ctx, "timer-run").await?;
            Ok(JsonValue::Null)
        })
        .await
        .expect("cancel completes");
        let cancellations = world.store.cancellations_of("timer-run");
        assert_eq!(cancellations.len(), 1);
        assert_eq!(
            cancellations[0].payload,
            Some(json!("Session ended before its timeout"))
        );
        assert_eq!(
            world.engine.get_run("timer-run").status().await.unwrap(),
            RunStatus::Cancelled
        );
    }

    #[tokio::test]
    async fn ignores_a_timer_that_already_reached_a_terminal_state() {
        let world = world();
        support::seed_completed_run(&world.engine, "timer-run", JsonValue::Null).await;
        let outcome = run_on(&world, "owner", |ctx| async move {
            cancel_session_timeout(&ctx, "timer-run").await?;
            Ok(JsonValue::Null)
        })
        .await;
        assert_eq!(outcome.expect("cancel resolves"), JsonValue::Null);
        assert_eq!(
            world.engine.get_run("timer-run").status().await.unwrap(),
            RunStatus::Completed
        );
    }

    #[tokio::test]
    async fn propagates_unexpected_timeout_runtime_failures() {
        let world = world();
        start_inbox_owner(&world, "session-1", "session-1", TIMEOUT_TOKEN).await;
        support::seed_running_run(&world.engine, "timer-run").await;
        world.store.fail_when("resume failed", |entry| {
            entry.kind == "hook_received" || entry.kind == "run_cancelled"
        });

        let signal = run_on(&world, "signaller", |ctx| async move {
            signal_session_timeout(&ctx, "session-1", TIMEOUT_TOKEN).await?;
            Ok(JsonValue::Null)
        })
        .await;
        let error = signal.expect_err("an unexpected resume failure propagates");
        assert!(error.to_string().contains("resume failed"), "{error}");

        let cancel = run_on(&world, "canceller", |ctx| async move {
            cancel_session_timeout(&ctx, "timer-run").await?;
            Ok(JsonValue::Null)
        })
        .await;
        let error = cancel.expect_err("an unexpected cancel failure propagates");
        assert!(error.to_string().contains("resume failed"), "{error}");
        world.store.disarm();
    }
}

mod timeout_control {
    //! `execution/session/timeout-control.test.ts`

    use super::*;
    use adam_session::session::timeout_control::SessionTimeoutControl;

    #[tokio::test]
    async fn starts_one_absolute_deadline_against_the_stable_command_inbox() {
        let world = world();
        run_on(&world, "owner-1", |ctx| async move {
            let mut control = SessionTimeoutControl::new(ctx, eve_deadline(), "wrun_1");
            control.start().await?;
            control.start().await?;
            Ok(JsonValue::Null)
        })
        .await
        .expect("owner completes");
        let timers = world.runs_of(&session_timeout_workflow_id()).await;
        assert_eq!(timers.len(), 1, "started exactly once");
        assert_eq!(
            timers[0].input,
            json!({
                "deadline": "2026-02-01T00:00:00Z",
                "ownerRunId": "owner-1",
                "token": "eve:session:wrun_1:inbox",
            })
        );
    }

    #[tokio::test]
    async fn cancels_the_active_timer_when_the_session_settles() {
        let world = world();
        run_on(&world, "owner-1", |ctx| async move {
            let mut control = SessionTimeoutControl::new(ctx, eve_deadline(), "wrun_1");
            control.start().await?;
            control.dispose().await?;
            control.dispose().await?;
            Ok(JsonValue::Null)
        })
        .await
        .expect("owner completes");
        let timers = world.runs_of(&session_timeout_workflow_id()).await;
        assert_eq!(timers.len(), 1);
        let cancellations = world.store.cancellations_of(&timers[0].run_id);
        assert_eq!(cancellations.len(), 1, "cancelled exactly once");
        assert_eq!(
            cancellations[0].payload,
            Some(json!("Session ended before its timeout"))
        );
    }

    #[tokio::test]
    async fn propagates_timer_startup_failures() {
        let world = world();
        let marker = Arc::new(parking_lot::Mutex::new(None::<String>));
        let seen = marker.clone();
        let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| {
            let seen = seen.clone();
            async move {
                let mut control = SessionTimeoutControl::new(ctx, eve_deadline(), "wrun_1");
                let started = control.start().await;
                *seen.lock() = started.as_ref().err().map(ToString::to_string);
                control.dispose().await?;
                Ok(JsonValue::Null)
            }
        })
        .await;
        world
            .store
            .fail_when("timer startup failed", |entry| entry.kind == "run_created");
        world.drive(handle.run_id(), 200).await;
        world.store.disarm();
        handle.return_value().await.expect("owner completes");
        let error = marker.lock().clone().expect("start() rejected");
        assert!(error.contains("timer startup failed"), "{error}");
        assert!(
            world
                .runs_of(&session_timeout_workflow_id())
                .await
                .is_empty()
        );
        assert!(
            !world
                .store
                .log()
                .iter()
                .any(|entry| entry.kind == "run_cancelled"),
            "dispose must not cancel a timer that never started"
        );
    }
}

mod timeout_workflow {
    //! `execution/session/timeout-workflow.test.ts`

    use super::*;
    use adam_workflow::StartOptions;
    use adam_workflow::executor::ExecutionOutcome;

    const TIMEOUT_TOKEN: &str = "session-1:session-timeout";

    #[tokio::test]
    async fn signals_the_session_only_after_its_durable_sleep_settles() {
        let world = world();
        let owner = start_inbox_owner(&world, "session-1", "session-1", TIMEOUT_TOKEN).await;
        let timer = world
            .engine
            .start(
                &session_timeout_workflow_id(),
                json!({
                    "deadline": eve_deadline(),
                    "ownerRunId": "session-1",
                    "token": TIMEOUT_TOKEN,
                }),
                StartOptions::default(),
            )
            .await
            .expect("start timer");

        // The durable sleep parks until the deadline, and nothing is signalled before it.
        let outcome = support::pump(&world.engine, timer.run_id()).await;
        assert_eq!(
            outcome,
            ExecutionOutcome::Parked {
                wake_at: Some(eve_deadline())
            }
        );
        let physical = session_inbox_hook_token(TIMEOUT_TOKEN);
        assert!(world.store.resumes_of(&physical).is_empty());

        // Waking at the deadline signals the owner.
        world.drive(timer.run_id(), 50).await;
        let resumes = world.store.resumes_of(&physical);
        assert_eq!(resumes.len(), 1);
        assert_eq!(
            resumes[0].payload,
            Some(json!({ "kind": "session-timeout", "ownerRunId": "session-1" }))
        );
        world.drive("session-1", 50).await;
        assert_eq!(
            owner.return_value().await.unwrap(),
            json!({ "kind": "session-timeout", "ownerRunId": "session-1" })
        );
    }
}

mod release_step {
    //! `execution/session-inbox/release-step.test.ts`

    use super::*;
    use adam_session::session_inbox::release_step::release_session_hooks;

    /// A run owning the session hooks `tokens` (physical tokens, as eve's step receives them).
    async fn seed_owner(world: &support::World, run_id: &str, tokens: &'static [&'static str]) {
        support::start_ctx(&world.engine, run_id, move |ctx| async move {
            let hooks: Vec<_> = tokens
                .iter()
                .map(|token| {
                    ctx.create_hook(adam_workflow::ctx::HookOptions {
                        token: Some((*token).to_string()),
                        ..Default::default()
                    })
                })
                .collect();
            for hook in &hooks {
                hook.get_conflict().await?;
            }
            hooks[0].next().await?;
            Ok(JsonValue::Null)
        })
        .await;
        support::pump(&world.engine, run_id).await;
    }

    fn disposals(world: &support::World) -> Vec<support::observed_store::Observed> {
        world
            .store
            .log()
            .into_iter()
            .filter(|entry| entry.kind == "hook_disposed")
            .collect()
    }

    #[tokio::test]
    async fn commits_disposal_for_each_exact_owned_hook() {
        let world = world();
        seed_owner(&world, "owner", &["stable", "alias"]).await;
        release_session_hooks(
            &world.engine,
            "owner",
            &["stable".to_string(), "alias".to_string()],
        )
        .await
        .expect("release succeeds");
        let disposed = disposals(&world);
        assert_eq!(disposed.len(), 2);
        assert!(
            disposed
                .iter()
                .all(|entry| entry.run_id.as_deref() == Some("owner"))
        );
        for token in ["stable", "alias"] {
            assert!(world.engine.get_hook_by_token(token).await.is_err());
        }
    }

    #[tokio::test]
    async fn finishes_a_retry_after_an_earlier_attempt_released_part_of_the_hook_set() {
        let world = world();
        // "stable" was released by the earlier attempt; only "alias" is still claimed.
        seed_owner(&world, "owner", &["alias"]).await;
        release_session_hooks(
            &world.engine,
            "owner",
            &["stable".to_string(), "alias".to_string()],
        )
        .await
        .expect("release succeeds");
        assert_eq!(disposals(&world).len(), 1);
    }

    #[tokio::test]
    async fn never_disposes_another_owners_claim() {
        let world = world();
        seed_owner(&world, "successor", &["stable"]).await;
        let error = release_session_hooks(&world.engine, "owner", &["stable".to_string()])
            .await
            .expect_err("another owner's claim is refused");
        assert!(
            error.to_string().contains("owned by another workflow"),
            "{error}"
        );
        assert!(disposals(&world).is_empty());
        assert_eq!(
            world
                .engine
                .get_hook_by_token("stable")
                .await
                .unwrap()
                .run_id,
            "successor"
        );
    }

    #[tokio::test]
    async fn propagates_disposal_failures_so_the_reader_is_not_stopped_early() {
        let world = world();
        seed_owner(&world, "owner", &["stable"]).await;
        world
            .store
            .fail_when("storage unavailable", |entry| entry.kind == "hook_disposed");
        let error = release_session_hooks(&world.engine, "owner", &["stable".to_string()])
            .await
            .expect_err("disposal failure propagates");
        world.store.disarm();
        assert!(error.to_string().contains("storage unavailable"), "{error}");
        assert_eq!(
            world
                .engine
                .get_hook_by_token("stable")
                .await
                .unwrap()
                .run_id,
            "owner"
        );
    }
}

mod continuation_conflict_step {
    //! `execution/continuation-conflict-step.test.ts`

    use super::*;
    use adam_protocol::SendCommand;
    use adam_session::continuation_conflict_step::settle_continuation_conflict;

    const ALIAS: &str = "slack:C1:T1";

    fn command() -> SendCommand {
        serde_json::from_value(json!({
            "auth": null,
            "kind": "send",
            "payload": { "message": "preserve me" },
            "requestId": "request-1",
        }))
        .expect("send command")
    }

    #[tokio::test]
    async fn forwards_a_losing_channel_delivery_and_retires_its_activity_collector() {
        let world = world();
        let winner = start_inbox_owner(&world, "wrun_owner", "session-1", ALIAS).await;
        support::seed_running_run(&world.engine, "wrun_collector").await;
        run_on(&world, "loser", |ctx| async move {
            settle_continuation_conflict(&ctx, ALIAS, Some(&command()), Some("wrun_collector"))
                .await
                .map_err(failed)?;
            Ok(JsonValue::Null)
        })
        .await
        .expect("settle completes");
        let resumes = world.store.resumes_of(&session_inbox_hook_token(ALIAS));
        assert_eq!(resumes.len(), 1);
        assert_eq!(
            resumes[0].payload,
            Some(serde_json::to_value(command()).unwrap())
        );
        let cancellations = world.store.cancellations_of("wrun_collector");
        assert_eq!(cancellations.len(), 1);
        assert_eq!(
            cancellations[0].payload,
            Some(json!(
                "Session candidate did not acquire continuation ownership"
            ))
        );
        world.drive("wrun_owner", 50).await;
        assert_eq!(
            winner.return_value().await.unwrap(),
            serde_json::to_value(command()).unwrap()
        );
    }

    #[tokio::test]
    async fn surfaces_a_vanished_alias_and_still_retires_the_losing_collector() {
        let world = world();
        support::seed_running_run(&world.engine, "wrun_collector").await;
        let outcome = run_on(&world, "loser", |ctx| async move {
            settle_continuation_conflict(&ctx, ALIAS, Some(&command()), Some("wrun_collector"))
                .await
                .map_err(failed)?;
            Ok(JsonValue::Null)
        })
        .await;
        let error = outcome.expect_err("the vanished alias surfaces");
        assert!(error.to_string().contains(ALIAS), "{error}");
        assert_eq!(world.store.cancellations_of("wrun_collector").len(), 1);
    }
}

mod resume {
    //! `execution/session-inbox/resume.test.ts`
    //!
    //! eve's receipt exposes `sessionId` as a lazily-hydrated promise so an alias caller that
    //! never asks for identity never reads hook metadata. adam's engine returns the resumed hook's
    //! metadata with the resume itself (no extra read), so the laziness cases reduce to the
    //! observable contract: the identity comes from the known address when there is one and from
    //! the owner's hook metadata otherwise, and a missing identity fails after acceptance.

    use super::*;
    use adam_protocol::inbox::session_command_hook_token;
    use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};

    /// A run owning the physical inbox hook for `token`, with the given hook metadata.
    async fn seed_hook(
        world: &support::World,
        run_id: &str,
        token: String,
        metadata: Option<JsonValue>,
    ) {
        support::start_ctx(&world.engine, run_id, move |ctx| {
            let token = token.clone();
            let metadata = metadata.clone();
            async move {
                let hook = ctx.create_hook(adam_workflow::ctx::HookOptions {
                    token: Some(session_inbox_hook_token(&token)),
                    metadata,
                    is_system: true,
                    ..Default::default()
                });
                hook.get_conflict().await?;
                hook.next().await?;
                Ok(JsonValue::Null)
            }
        })
        .await;
        support::pump(&world.engine, run_id).await;
    }

    #[tokio::test]
    async fn resumes_the_current_owner_while_preserving_public_session_identity() {
        let world = world();
        let token = session_command_hook_token("session-1");
        seed_hook(
            &world,
            "owner-2",
            token.clone(),
            Some(json!({ "sessionId": "session-1" })),
        )
        .await;
        let receipt = resume_session_inbox(
            &world.engine,
            &SessionAddress::Token(token.clone()),
            json!({ "kind": "clear" }),
        )
        .await
        .expect("resume succeeds");
        assert_eq!(receipt.owner_run_id, "owner-2");
        assert_eq!(receipt.session_id, "session-1");
        let resumes = world.store.resumes_of(&session_inbox_hook_token(&token));
        assert_eq!(resumes.len(), 1);
        assert_eq!(resumes[0].payload, Some(json!({ "kind": "clear" })));
    }

    #[tokio::test]
    async fn resolves_a_saved_public_address_through_the_stable_token() {
        let world = world();
        let token = session_command_hook_token("session-1");
        seed_hook(
            &world,
            "owner-2",
            token.clone(),
            Some(json!({ "sessionId": "session-1" })),
        )
        .await;
        resume_session_inbox(
            &world.engine,
            &SessionAddress::session("session-1"),
            json!({ "kind": "compact" }),
        )
        .await
        .expect("resume succeeds");
        let resumes = world.store.resumes_of(&session_inbox_hook_token(&token));
        assert_eq!(resumes.len(), 1);
        assert_eq!(resumes[0].payload, Some(json!({ "kind": "compact" })));
    }

    #[tokio::test]
    async fn does_not_hydrate_metadata_until_an_accepted_alias_caller_asks_for_identity() {
        // The alias's identity comes from the owning hook's metadata, not the executor run id.
        let world = world();
        seed_hook(
            &world,
            "successor",
            "channel:alias".into(),
            Some(json!({ "sessionId": "anchor" })),
        )
        .await;
        let receipt = resume_session_inbox(
            &world.engine,
            &SessionAddress::Token("channel:alias".into()),
            json!({ "kind": "clear" }),
        )
        .await
        .expect("resume succeeds");
        assert_eq!(receipt.owner_run_id, "successor");
        assert_eq!(receipt.session_id, "anchor");
        assert_eq!(
            world
                .store
                .resumes_of(&session_inbox_hook_token("channel:alias"))
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn never_reads_metadata_for_a_known_session_address() {
        // The owner's metadata names a different session; a known address wins regardless.
        let world = world();
        seed_hook(
            &world,
            "successor",
            session_command_hook_token("anchor"),
            Some(json!({ "sessionId": "not-the-anchor" })),
        )
        .await;
        let receipt = resume_session_inbox(
            &world.engine,
            &SessionAddress::session("anchor"),
            json!({ "kind": "clear" }),
        )
        .await
        .expect("resume succeeds");
        assert_eq!(receipt.session_id, "anchor");
    }

    #[tokio::test]
    async fn does_not_substitute_the_executor_for_missing_session_identity() {
        let world = world();
        seed_hook(&world, "successor", "alias".into(), None).await;
        let error = resume_session_inbox(
            &world.engine,
            &SessionAddress::Token("alias".into()),
            json!({ "kind": "clear" }),
        )
        .await
        .expect_err("a missing identity is not replaced by the executor run id");
        assert!(error.to_string().contains("command accepted"), "{error}");
        // The command itself was delivered exactly once.
        assert_eq!(
            world
                .store
                .resumes_of(&session_inbox_hook_token("alias"))
                .len(),
            1
        );
    }
}

mod inbox {
    //! `execution/session-inbox/inbox.test.ts`, plus
    //! `execution/session-inbox/inbox.integration.test.ts`.
    //!
    //! eve feeds scripted reads into mocked hooks; here each case is a real owner run whose body
    //! claims real hooks, parks on the inbox, and reads what the test resumes onto those hooks
    //! through the engine. eve's always-running per-hook pump is `SessionInbox::with_pump` here
    //! (the session program runs its whole loop under it), so the observer and interrupt cases
    //! run their waits under the pump instead of on a bare promise.
    //!
    //! `inbox.integration.test.ts` runs the same `SessionInbox` mechanism through eve's own
    //! testing workflows (`sessionCommandInboxWorkflow`, `sessionHookPumpWorkflow`); adam has no
    //! separate testing-workflow module since every case here already runs against the real
    //! engine, not a mock. Two of its four cases are already exercised, hand-checked below:
    //! - "keeps every claimed continuation address active" ~
    //!   [`keeps_every_continuation_alias_active_after_later_claims`]: same claim-stays-active-
    //!   after-a-later-claim and dispose-releases-every-alias behavior, with a different message
    //!   count/order and an added claim/dispose assertion eve's case does not make. eve claims its
    //!   replacement token after starting a `next()` wait rather than before; adam's `next()` pump
    //!   loop re-reads `sources` every iteration, so claiming eagerly (as this test does) exercises
    //!   the same "claim during an outstanding wait" path with no ordering-sensitive branch to miss.
    //! - "accepts commands alternately through the stable ID and channel aliases" ~
    //!   [`multiplexes_the_stable_session_inbox_and_continuation_alias`]: same stable/alias
    //!   multiplexing. eve's case also exercises its own testing workflow's `"deliver"` (batch)
    //!   decoding, which is a session-admission-layer concern (`session/admission.rs`,
    //!   `session_inbox::protocol`) tested separately, not part of `SessionInbox` itself.
    //!
    //! The other two are ported fresh below: "stamps the public session id onto every inbox hook"
    //! and "pumps a burst across aliases while the owner waits on an independent hook". Both keep
    //! this file's convention of reading back the full envelope (`send(..)`'s `{kind, payload}`
    //! shape) rather than eve's testing workflow, which unwraps `payload.message` for its own
    //! return value.

    use super::*;
    use adam_protocol::JsonValue;
    use adam_protocol::inbox::SESSION_INBOX_SESSION_ID_METADATA_KEY;
    use adam_session::error::SessionError;
    use adam_workflow::executor::ExecutionOutcome;

    fn send(message: &str) -> JsonValue {
        json!({ "kind": "send", "payload": { "message": message } })
    }

    fn session_error(error: SessionError) -> WorkflowError {
        failed(error)
    }

    /// Starts an owner run whose body gets a fresh `session-1` inbox, and pumps it to its first
    /// park (every claim registered, the body waiting on the inbox).
    async fn start_owner<F, Fut>(
        world: &support::World,
        run_id: &str,
        body: F,
    ) -> adam_workflow::RunHandle
    where
        F: Fn(SessionInbox, WorkflowCtx) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<JsonValue, WorkflowError>> + Send + 'static,
    {
        let body = Arc::new(body);
        let handle = support::start_ctx(&world.engine, run_id, move |ctx| {
            let body = body.clone();
            async move {
                let inbox = SessionInbox::new(ctx.clone(), "session-1");
                body(inbox, ctx).await
            }
        })
        .await;
        let outcome = support::pump(&world.engine, run_id).await;
        assert!(
            matches!(
                outcome,
                ExecutionOutcome::Parked { .. } | ExecutionOutcome::Terminal(_)
            ),
            "{outcome:?}"
        );
        handle
    }

    async fn deliver(world: &support::World, token: &str, payload: JsonValue) {
        world
            .engine
            .resume_hook(&session_inbox_hook_token(token), payload)
            .await
            .expect("resume the claimed hook");
    }

    async fn finish(world: &support::World, handle: &adam_workflow::RunHandle) -> JsonValue {
        world.drive(handle.run_id(), 100).await;
        handle.return_value().await.expect("owner completes")
    }

    async fn is_claimed(world: &support::World, token: &str) -> bool {
        world
            .engine
            .get_hook_by_token(&session_inbox_hook_token(token))
            .await
            .is_ok()
    }

    async fn read(inbox: &SessionInbox) -> Result<JsonValue, WorkflowError> {
        Ok(inbox
            .next()
            .await
            .map_err(session_error)?
            .unwrap_or(JsonValue::Null))
    }

    #[tokio::test]
    async fn multiplexes_the_stable_session_inbox_and_continuation_alias() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("channel")
                .await
                .map_err(session_error)?;
            let first = read(&inbox).await?;
            let second = read(&inbox).await?;
            inbox.dispose();
            Ok(json!([first, second]))
        })
        .await;
        deliver(&world, "stable", send("by id")).await;
        deliver(&world, "channel", json!({ "kind": "clear" })).await;
        assert_eq!(
            finish(&world, &owner).await,
            json!([send("by id"), { "kind": "clear" }])
        );
    }

    #[tokio::test]
    async fn retains_tool_traffic_and_gated_callbacks_in_the_same_stable_queue() {
        let auth_callback = json!({
            "kind": "authorization-callback",
            "payloads": [{
                "authorizationCallback": {
                    "callback": { "method": "GET", "params": { "code": "abc" } },
                    "connectionName": "weather",
                },
            }],
        });
        let report = json!({
            "kind": "report",
            "from": {
                "callId": "call",
                "execution": "blocking",
                "input": {},
                "runId": "tool-run",
                "sequence": 0,
                "stepIndex": 0,
                "toolName": "work",
                "turnId": "turn-1",
            },
            "update": "working",
        });
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            let mut read_back = Vec::new();
            for _ in 0..3 {
                read_back.push(read(&inbox).await?);
            }
            let drained = inbox.drain().map_err(session_error)?;
            let released = inbox.release().await.map_err(session_error)?;
            Ok(json!({
                "read": read_back,
                "drained": drained,
                "released": released,
                "claimed": inbox.claimed_tokens(),
            }))
        })
        .await;
        deliver(&world, "stable", auth_callback.clone()).await;
        deliver(&world, "stable", report.clone()).await;
        deliver(&world, "stable", send("hello")).await;
        let result = finish(&world, &owner).await;
        assert_eq!(
            result["read"],
            json!([auth_callback, report, send("hello")])
        );
        assert_eq!(result["drained"], json!([]));
        assert_eq!(result["released"], json!([]));
        // One stable hook carried every kind of traffic.
        let hooks_created = world
            .store
            .log()
            .into_iter()
            .filter(|entry| entry.kind == "hook_created")
            .count();
        assert_eq!(hooks_created, 1);
    }

    #[tokio::test]
    async fn keeps_every_continuation_alias_active_after_later_claims() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("old")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("replacement")
                .await
                .map_err(session_error)?;
            let first = read(&inbox).await?;
            let second = read(&inbox).await?;
            inbox.dispose();
            Ok(json!([first, second]))
        })
        .await;
        for token in ["stable", "old", "replacement"] {
            assert!(is_claimed(&world, token).await, "{token} is claimed");
        }
        deliver(&world, "old", send("old")).await;
        deliver(&world, "replacement", send("replacement")).await;
        assert_eq!(
            finish(&world, &owner).await,
            json!([send("old"), send("replacement")])
        );
        for token in ["stable", "old", "replacement"] {
            assert!(!is_claimed(&world, token).await, "{token} is disposed");
        }
    }

    #[tokio::test]
    async fn adds_a_first_continuation_alias_to_an_existing_stable_wait() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("channel")
                .await
                .map_err(session_error)?;
            let anchored = read(&inbox).await?;
            inbox.dispose();
            Ok(anchored)
        })
        .await;
        deliver(&world, "channel", send("anchored")).await;
        assert_eq!(finish(&world, &owner).await, send("anchored"));
    }

    #[tokio::test]
    async fn disposes_a_conflicting_continuation_candidate_without_releasing_current_ownership() {
        let world = world();
        support::seed_hook_gated_run(
            &world.engine,
            "wrun_owner",
            &session_inbox_hook_token("candidate"),
        )
        .await;
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("current")
                .await
                .map_err(session_error)?;
            let conflict = match inbox.claim_session_hook("candidate").await {
                Err(SessionError::HookConflict {
                    token,
                    conflicting_run_id,
                }) => json!({ "token": token, "conflictingRunId": conflicting_run_id }),
                other => json!({ "unexpected": format!("{other:?}") }),
            };
            let claimed = inbox.claimed_tokens();
            // Park so the test can inspect ownership while the conflict is settled.
            read(&inbox).await?;
            inbox.dispose();
            Ok(json!({ "conflict": conflict, "claimed": claimed }))
        })
        .await;
        assert!(is_claimed(&world, "current").await);
        assert_eq!(
            world
                .engine
                .get_hook_by_token(&session_inbox_hook_token("candidate"))
                .await
                .unwrap()
                .run_id,
            "wrun_owner"
        );
        deliver(&world, "stable", send("wake")).await;
        let result = finish(&world, &owner).await;
        assert_eq!(
            result["conflict"],
            json!({
                "token": session_inbox_hook_token("candidate"),
                "conflictingRunId": "wrun_owner",
            })
        );
        assert_eq!(result["claimed"], json!(["stable", "current"]));
        assert!(
            !is_claimed(&world, "current").await,
            "disposed with the inbox"
        );
    }

    #[tokio::test]
    async fn deduplicates_session_hooks_and_preserves_their_claim_order() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("channel")
                .await
                .map_err(session_error)?;
            let claimed = inbox.claimed_tokens();
            read(&inbox).await?;
            inbox.dispose();
            Ok(json!(claimed))
        })
        .await;
        let stable = world
            .engine
            .get_hook_by_token(&session_inbox_hook_token("stable"))
            .await
            .expect("stable hook");
        assert_eq!(stable.metadata, Some(json!({ "sessionId": "session-1" })));
        let hooks_created = world
            .store
            .log()
            .into_iter()
            .filter(|entry| entry.kind == "hook_created")
            .count();
        assert_eq!(hooks_created, 2);
        deliver(&world, "stable", send("wake")).await;
        assert_eq!(finish(&world, &owner).await, json!(["stable", "channel"]));
    }

    #[tokio::test]
    async fn rejects_empty_tokens() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            let empty = inbox
                .claim_session_hook("")
                .await
                .expect_err("an empty token is refused")
                .to_string();
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox.dispose();
            Ok(json!(empty))
        })
        .await;
        let error = finish(&world, &owner).await;
        assert!(error.as_str().unwrap().contains("nonempty"), "{error}");
    }

    #[tokio::test]
    async fn bounds_the_address_set_without_charging_repeated_claims() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            let tokens: Vec<String> = (0..256).map(|index| format!("token-{index}")).collect();
            for token in &tokens {
                inbox
                    .claim_session_hook(token)
                    .await
                    .map_err(session_error)?;
            }
            inbox
                .claim_session_hook(&tokens[0])
                .await
                .map_err(session_error)?;
            let overflow = inbox
                .claim_session_hook("one-too-many")
                .await
                .expect_err("the 257th address is refused")
                .to_string();
            let claimed = inbox.claimed_tokens();
            inbox.dispose();
            Ok(json!({ "overflow": overflow, "claimed": claimed.len(), "same": claimed == tokens }))
        })
        .await;
        let result = finish(&world, &owner).await;
        assert!(
            result["overflow"].as_str().unwrap().contains("at most 256"),
            "{result}"
        );
        assert_eq!(result["claimed"], json!(256));
        assert_eq!(result["same"], json!(true));
    }

    #[tokio::test]
    async fn disposes_every_alias_with_the_inbox() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("alias")
                .await
                .map_err(session_error)?;
            read(&inbox).await?;
            inbox.dispose();
            // Disposal does not end the owner: it keeps running after releasing its hooks.
            Ok(json!(inbox.claimed_tokens()))
        })
        .await;
        assert!(is_claimed(&world, "alias").await);
        deliver(&world, "stable", send("wake")).await;
        assert_eq!(finish(&world, &owner).await, json!([]));
        assert!(!is_claimed(&world, "stable").await);
        assert!(!is_claimed(&world, "alias").await);
    }

    /// Resolves once `condition` holds. Run under `with_pump`, it is re-polled after every
    /// payload the pump accepts — the Rust shape of eve awaiting a hook read it resolved.
    fn until(condition: impl Fn() -> bool) -> impl std::future::Future<Output = ()> {
        futures::future::poll_fn(move |_| {
            if condition() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
    }

    type Seen = Arc<parking_lot::Mutex<Vec<JsonValue>>>;

    fn recorder() -> (Seen, adam_session::session_inbox::inbox::InboxObserver) {
        let seen: Seen = Arc::default();
        let sink = seen.clone();
        (
            seen,
            Arc::new(move |payload| sink.lock().push(payload.clone())),
        )
    }

    /// A gate hook outside the inbox: the owner parks on it without pumping its session hooks.
    async fn park_on_gate(ctx: &WorkflowCtx, token: &str) -> Result<(), WorkflowError> {
        let gate = ctx.create_hook(adam_workflow::HookOptions {
            token: Some(token.to_string()),
            ..Default::default()
        });
        gate.next().await?;
        gate.dispose();
        Ok(())
    }

    #[tokio::test]
    async fn notifies_delivery_observers_promptly_and_replays_unread_deliveries_on_subscription() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            let (observed, observer) = recorder();
            let subscription = inbox.on_delivery(observer);
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            // No consumer read: the pump alone notifies the observer.
            let seen = observed.clone();
            inbox
                .with_pump(until(move || !seen.lock().is_empty()))
                .await;
            drop(subscription);
            let (late, late_observer) = recorder();
            let _late = inbox.on_delivery(late_observer);
            let drained = inbox.drain().map_err(session_error)?;
            inbox.dispose();
            let observed = observed.lock().clone();
            let late = late.lock().clone();
            Ok(json!({ "observed": observed, "late": late, "drained": drained }))
        })
        .await;
        deliver(&world, "stable", send("correction")).await;
        let result = finish(&world, &owner).await;
        assert_eq!(result["observed"], json!([send("correction")]));
        assert_eq!(result["late"], json!([send("correction")]));
        assert_eq!(result["drained"], json!([send("correction")]));
    }

    #[tokio::test]
    async fn pushes_cancellation_to_interrupt_handlers_without_consuming_messages_awaiting_a_committed_boundary()
     {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            let (interrupts, handler) = recorder();
            let _subscription = inbox.on_interrupt(handler);
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            let seen = interrupts.clone();
            inbox
                .with_pump(until(move || !seen.lock().is_empty()))
                .await;
            let drained = inbox.drain().map_err(session_error)?;
            inbox.dispose();
            let interrupt = interrupts.lock()[0].clone();
            Ok(json!({ "interrupt": interrupt, "drained": drained }))
        })
        .await;
        deliver(&world, "stable", send("steer me")).await;
        deliver(
            &world,
            "stable",
            json!({ "kind": "cancel", "turnId": "turn-1" }),
        )
        .await;
        let result = finish(&world, &owner).await;
        assert_eq!(
            result["interrupt"],
            json!({ "kind": "cancel", "turnId": "turn-1" })
        );
        assert_eq!(
            result["drained"],
            json!([send("steer me"), { "kind": "cancel", "turnId": "turn-1" }])
        );
    }

    #[tokio::test]
    async fn keeps_a_pushed_cancellation_queued_for_the_consumer() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            let (interrupts, handler) = recorder();
            let _subscription = inbox.on_interrupt(handler);
            let seen = interrupts.clone();
            inbox
                .with_pump(until(move || !seen.lock().is_empty()))
                .await;
            let drained = inbox.drain().map_err(session_error)?;
            let released = inbox.release().await.map_err(session_error)?;
            let interrupt = interrupts.lock()[0].clone();
            Ok(json!({ "interrupt": interrupt, "drained": drained, "released": released }))
        })
        .await;
        deliver(&world, "stable", json!({ "kind": "cancel" })).await;
        let result = finish(&world, &owner).await;
        assert_eq!(result["interrupt"], json!({ "kind": "cancel" }));
        assert_eq!(result["drained"], json!([{ "kind": "cancel" }]));
        assert_eq!(result["released"], json!([]));
    }

    #[tokio::test]
    async fn stops_notifying_an_unsubscribed_interrupt_handler() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            let (handled, handler) = recorder();
            let subscription = inbox.on_interrupt(handler);
            let seen = handled.clone();
            inbox
                .with_pump(until(move || !seen.lock().is_empty()))
                .await;
            drop(subscription);
            // Stands in for eve's `await second.promise`: tells the body the reset was read.
            let (probe, probe_handler) = recorder();
            let _probe = inbox.on_interrupt(probe_handler);
            let seen = probe.clone();
            inbox
                .with_pump(until(move || !seen.lock().is_empty()))
                .await;
            let drained = inbox.drain().map_err(session_error)?;
            inbox.dispose();
            let handled = handled.lock().clone();
            Ok(json!({ "handled": handled, "drained": drained }))
        })
        .await;
        deliver(
            &world,
            "stable",
            json!({ "kind": "cancel", "turnId": "turn-1" }),
        )
        .await;
        support::pump(&world.engine, "owner-1").await;
        deliver(&world, "stable", json!({ "kind": "reset" })).await;
        let result = finish(&world, &owner).await;
        assert_eq!(
            result["handled"],
            json!([{ "kind": "cancel", "turnId": "turn-1" }])
        );
        assert_eq!(
            result["drained"],
            json!([{ "kind": "cancel", "turnId": "turn-1" }, { "kind": "reset" }])
        );
    }

    #[tokio::test]
    async fn pumps_several_messages_before_the_owner_reads_and_drains_them_exactly_once() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("alias")
                .await
                .map_err(session_error)?;
            let (observed, observer) = recorder();
            let _subscription = inbox.on_delivery(observer);
            let seen = observed.clone();
            inbox.with_pump(until(move || seen.lock().len() == 3)).await;
            let first = inbox.drain().map_err(session_error)?;
            let second = inbox.drain().map_err(session_error)?;
            let released = inbox.release().await.map_err(session_error)?;
            Ok(json!({ "first": first, "second": second, "released": released }))
        })
        .await;
        // Arrival order interleaves the two addresses; the queue keeps journal order.
        deliver(&world, "stable", send("first")).await;
        deliver(&world, "alias", send("second")).await;
        deliver(&world, "stable", send("third")).await;
        let result = finish(&world, &owner).await;
        assert_eq!(
            result["first"],
            json!([send("first"), send("second"), send("third")])
        );
        assert_eq!(result["second"], json!([]));
        assert_eq!(result["released"], json!([]));
    }

    #[tokio::test]
    async fn keeps_pumping_so_a_cancel_behind_a_burst_of_unread_messages_still_interrupts() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            let (interrupts, handler) = recorder();
            let _subscription = inbox.on_interrupt(handler);
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            let seen = interrupts.clone();
            inbox
                .with_pump(until(move || !seen.lock().is_empty()))
                .await;
            let drained = inbox.drain().map_err(session_error)?;
            inbox.dispose();
            let interrupt = interrupts.lock()[0].clone();
            Ok(json!({ "interrupt": interrupt, "drained": drained.len() }))
        })
        .await;
        for index in 0..1500 {
            deliver(&world, "stable", send(&format!("message {index}"))).await;
        }
        deliver(&world, "stable", json!({ "kind": "cancel" })).await;
        let result = finish(&world, &owner).await;
        assert_eq!(result["interrupt"], json!({ "kind": "cancel" }));
        assert_eq!(result["drained"], json!(1501));
    }

    #[tokio::test]
    async fn surfaces_a_failed_reader_instead_of_silently_leaving_the_owner_asleep() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            let outcome = match inbox.next().await {
                Ok(payload) => json!({ "read": payload }),
                Err(error) => json!({ "error": error.to_string() }),
            };
            // The failure stays latched for every later read.
            let latched = inbox.has_pending().is_err() && inbox.drain().is_err();
            inbox.dispose();
            Ok(json!({ "outcome": outcome, "latched": latched }))
        })
        .await;
        // The engine reports the claimed hook as lost: the reader fails rather than hanging.
        world.store.rewrite_listed(|mut event| {
            if let adam_workflow::EventData::HookReceived { payload, .. } = &event.data
                && payload["kind"] == "reader-failure"
            {
                event.data = adam_workflow::EventData::HookConflict {
                    token: session_inbox_hook_token("stable"),
                    conflicting_run_id: Some("reader failed".into()),
                };
            }
            event
        });
        deliver(&world, "stable", json!({ "kind": "reader-failure" })).await;
        let result = finish(&world, &owner).await;
        let error = result["outcome"]["error"].as_str().unwrap_or_default();
        assert!(error.contains("reader failed"), "{result}");
        assert_eq!(result["latched"], json!(true));
    }

    #[tokio::test]
    async fn accounts_for_an_accepted_unread_command_before_releasing_ownership() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, ctx| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            // The owner is busy elsewhere: nothing pumps the session hook.
            park_on_gate(&ctx, "gate").await?;
            let released = inbox.release().await.map_err(session_error)?;
            Ok(json!(released))
        })
        .await;
        deliver(&world, "stable", send("during release")).await;
        world
            .engine
            .resume_hook("gate", json!({}))
            .await
            .expect("open the gate");
        assert_eq!(
            finish(&world, &owner).await,
            json!([send("during release")])
        );
        assert!(!is_claimed(&world, "stable").await);
        let disposals = world
            .store
            .log()
            .into_iter()
            .filter(|entry| entry.kind == "hook_disposed")
            .count();
        assert!(disposals >= 1, "release commits disposal durably");
    }

    #[tokio::test]
    async fn restores_released_payloads_ahead_of_commands_accepted_after_reclaiming() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, ctx| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            park_on_gate(&ctx, "gate").await?;
            let released = inbox.release().await.map_err(session_error)?;
            let released_json = json!(released.clone());
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            let pending = inbox.clone();
            inbox
                .with_pump(until(move || pending.has_pending().unwrap_or(true)))
                .await;
            let mut restored = released;
            restored.push(send("second released"));
            inbox.restore(restored).map_err(session_error)?;
            let drained = inbox.drain().map_err(session_error)?;
            inbox.dispose();
            Ok(json!({ "released": released_json, "drained": drained }))
        })
        .await;
        deliver(&world, "stable", send("released")).await;
        world
            .engine
            .resume_hook("gate", json!({}))
            .await
            .expect("open the gate");
        support::pump(&world.engine, "owner-1").await;
        assert!(is_claimed(&world, "stable").await, "reclaimed");
        deliver(&world, "stable", send("after reclaim")).await;
        let result = finish(&world, &owner).await;
        assert_eq!(result["released"], json!([send("released")]));
        assert_eq!(
            result["drained"],
            json!([
                send("released"),
                send("second released"),
                send("after reclaim"),
            ])
        );
    }

    /// Ports "stamps the public session id onto every inbox hook"
    /// (`execution/session-inbox/inbox.integration.test.ts`).
    #[tokio::test]
    async fn stamps_the_public_session_id_onto_every_inbox_hook() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, _| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("channel")
                .await
                .map_err(session_error)?;
            let first = read(&inbox).await?;
            inbox.dispose();
            Ok(first)
        })
        .await;
        for token in ["stable", "channel"] {
            let hook = world
                .engine
                .get_hook_by_token(&session_inbox_hook_token(token))
                .await
                .expect("claimed hook exists");
            assert_eq!(
                hook.metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get(SESSION_INBOX_SESSION_ID_METADATA_KEY)),
                Some(&json!("session-1")),
                "hook {token}"
            );
        }
        deliver(&world, "stable", send("done")).await;
        finish(&world, &owner).await;
    }

    /// Ports "pumps a burst across aliases while the owner waits on an independent hook"
    /// (`execution/session-inbox/inbox.integration.test.ts`).
    #[tokio::test]
    async fn pumps_a_burst_across_aliases_while_the_owner_waits_on_an_independent_hook() {
        let world = world();
        let owner = start_owner(&world, "owner-1", |inbox, ctx| async move {
            inbox
                .claim_session_hook("stable")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("first")
                .await
                .map_err(session_error)?;
            inbox
                .claim_session_hook("second")
                .await
                .map_err(session_error)?;
            let release = ctx.create_hook(adam_workflow::HookOptions {
                token: Some("pump:release".to_string()),
                ..Default::default()
            });
            // Waits on an address the inbox never claimed, while `with_pump` keeps draining the
            // claimed aliases in the background — eve's `sessionHookPumpWorkflow`.
            inbox.with_pump(release.next()).await?;
            release.dispose();
            let mut messages = Vec::new();
            for _ in 0..6 {
                messages.push(read(&inbox).await?);
            }
            inbox.dispose();
            Ok(json!(messages))
        })
        .await;
        for token in ["stable", "first", "second"] {
            assert!(is_claimed(&world, token).await, "{token} is claimed");
        }
        let messages: Vec<JsonValue> = ["one", "two", "three", "four", "five", "six"]
            .into_iter()
            .map(send)
            .collect();
        let tokens = ["stable", "first", "second"];
        for (index, message) in messages.iter().enumerate() {
            deliver(&world, tokens[index % tokens.len()], message.clone()).await;
        }
        world
            .engine
            .resume_hook("pump:release", JsonValue::Null)
            .await
            .expect("release the independent hook");
        assert_eq!(finish(&world, &owner).await, json!(messages));
    }
}

/// The existing public low-level wrapper keeps its unkeyed, uncached behavior.
mod unkeyed_resume_compatibility {
    use super::*;
    use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};
    use adam_workflow::{EventData, WorldStore};

    #[tokio::test]
    async fn repeated_legacy_control_payloads_are_distinct_actual_native_receipts() {
        let world = world();
        let _owner =
            start_inbox_owner(&world, "owner-unkeyed", "public-session", "alias:unkeyed").await;
        let address = SessionAddress::Token("alias:unkeyed".into());
        let payload = json!({"kind":"clear"});
        let first = resume_session_inbox(&world.engine, &address, payload.clone())
            .await
            .unwrap();
        let second = resume_session_inbox(&world.engine, &address, payload.clone())
            .await
            .unwrap();
        assert_eq!(first.owner_run_id, "owner-unkeyed");
        assert_eq!(first.session_id, "public-session");
        assert_eq!(second.owner_run_id, first.owner_run_id);
        assert_eq!(second.session_id, first.session_id);
        let events = world
            .store
            .list_events("owner-unkeyed", 0, 100)
            .await
            .unwrap();
        let received: Vec<_> = events
            .iter()
            .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
            .collect();
        assert_eq!(received.len(), 2);
        assert_ne!(received[0].event_id, received[1].event_id);
        for event in received {
            assert_eq!(event.resume_id, None);
            assert!(
                matches!(&event.data, EventData::HookReceived { payload: actual, .. } if actual == &payload)
            );
        }
    }

    #[tokio::test]
    async fn committed_low_level_ack_loss_propagates_without_retry_and_next_call_resolves_fresh() {
        let world = world();
        let _first =
            start_inbox_owner(&world, "first-owner", "first-public", "alias:ack-loss").await;
        let address = SessionAddress::Token("alias:ack-loss".into());
        world
            .store
            .fail_after_when("low-level ACK lost", |entry| entry.kind == "hook_received");
        let error = resume_session_inbox(&world.engine, &address, json!({"kind":"compact"}))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("low-level ACK lost"), "{error}");
        let native = world
            .store
            .list_events("first-owner", 0, 100)
            .await
            .unwrap();
        assert_eq!(
            native
                .iter()
                .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
                .count(),
            1
        );
        assert_eq!(
            world
                .store
                .resumes_of(&session_inbox_hook_token("alias:ack-loss"))
                .len(),
            1
        );
        world.store.disarm();
        world
            .engine
            .cancel_run("first-owner", Some("actual replacement".into()))
            .await
            .unwrap();
        let _second =
            start_inbox_owner(&world, "second-owner", "second-public", "alias:ack-loss").await;
        assert!(
            !world
                .store
                .list_events("second-owner", 0, 100)
                .await
                .unwrap()
                .iter()
                .any(|event| matches!(event.data, EventData::HookReceived { .. }))
        );
        let accepted = resume_session_inbox(&world.engine, &address, json!({"kind":"clear"}))
            .await
            .unwrap();
        assert_eq!(accepted.owner_run_id, "second-owner");
        assert_eq!(accepted.session_id, "second-public");
        assert_eq!(
            world
                .store
                .resumes_of(&session_inbox_hook_token("alias:ack-loss"))
                .len(),
            2,
            "only the explicit second call may write to the successor"
        );
    }
}
