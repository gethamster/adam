//! Port of eve's `execution/workflow-runtime.test.ts` against [`SessionRuntime`].
//!
//! eve mocks `@workflow/core/runtime` (`start`, `resumeHook`, `getHookByToken`, `getRun`) and
//! asserts on the recorded calls. adam's engine has no such seam, so these cases run a real
//! in-memory [`adam_workflow::Engine`] behind an [`ObservedStore`]: a `resumeHook` call is the
//! store's `hook_received` append for that token, a `start` call is the run the store now holds
//! (its input and attributes), and an injected storage fault stands in for an unexpected
//! backing-store rejection. Inbox owners are stand-in sessions that the runtime accepts as real
//! ones: `workflowEntry` runs on this deployment whose `SessionInbox` address is admitted with
//! the run (`sessionId` = run id), as a native session's is. For a `createSession` start the same
//! stub completes at once, so the started run can be inspected without running a model.
//!
//! Not ported, with reasons:
//! - "detaches Workflow telemetry only from marked agent contexts": adam's `Engine::start` never
//!   reads the ambient OTel context, so there is no parent to detach.
//! - `session owner starts` (2 cases: "rejects non-exact deployment selectors", "starts a
//!   successor on the accepted deployment with the original stream"): the `session/handoff*`
//!   family is intentionally absent from adam (see the crate docs).
//! - "maps missing and terminal targets to 'no_active_turn'" covers adam's
//!   `HookNotFound`/`RunNotFound`/`RunExpired` mapping through a missing hook and a completed
//!   owner; `EntityConflictError` has no adam counterpart on the resume path.
//!
//! The `waitForCommandHookOwner` cases are ported in `wait_for_command_hook_owner.rs` (adam's
//! owner lookup runs as a journaled step of the parent). The activity-collector `createSession`
//! cases are ported at the end of this file; adam now admits the collector launch with the root
//! session and starts it from inside that session, so they assert the admitted launch, and the
//! failed-collector case runs on a real session in `session_runtime.rs`. The six `createSession trace seed
//! allocation` cases need the instrumentation runtime, which sits above this crate; they are
//! ported in `adam-instrumentation-runtime/tests/create_session_trace_seed_eve_ports.rs`
//! (porting them found that `createSession` never allocated the session trace seed at ingress).
//!
//! Adapted: eve's workflow input carries `kind: "initial"` (the handoff discriminant, absent in
//! adam) and omits `sessionTimeoutMs` when unset; adam's `WorkflowEntryInput` always materializes
//! the default. The selector cases assert the fields eve pins, not the whole object.

// The reset case polls a spawned dispatch in real time, as the host would.
#![allow(clippy::disallowed_methods)]

mod support;

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{ExternalInvocation, RunInput, RunInputMessage, Runtime};
use adam_protocol::stable_workflow_names::{
    ACTIVITY_COLLECTOR_WORKFLOW_NAME, SESSION_TIMEOUT_WORKFLOW_NAME, STABLE_ID_BASE,
    WORKFLOW_TOOL_RUN_WORKFLOW_NAME, activity_collector_workflow_id, session_timeout_workflow_id,
    stable_workflow_id, workflow_entry_workflow_id,
};
use adam_protocol::{
    CancelCommand, GetEventStreamOptions, ResetCommand, RunMode, SendCommand, SessionCommand,
    SessionCommandResult, UserContent,
};
use adam_session::session_inbox::address::{
    SESSION_INBOX_SESSION_ID_METADATA_KEY, session_command_hook_token, session_inbox_hook_token,
};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, HookPurpose, MemoryStore, StartHook, StartOptions, WorkflowError,
};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value as JsonValue, json};
use support::bundle::{BUNDLED_SESSION_TIMEOUT_MS, install_bundle, model_reference};
use support::observed_store::ObservedStore;

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

struct Harness {
    engine: Arc<Engine>,
    store: Arc<ObservedStore>,
    runtime: Arc<SessionRuntime>,
}

fn harness() -> Harness {
    let store = ObservedStore::new(Arc::new(MemoryStore::new()));
    let shared: adam_workflow::store::SharedStore = store.clone();
    let engine = Engine::new(
        shared,
        adam_workflow::WorkflowRegistry::new(),
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("dpl_current")
        },
    );
    register_workflow_entry(&engine);
    let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    Harness {
        engine,
        store,
        runtime,
    }
}

/// Marks a `workflowEntry` input as a stand-in session owner rather than a `createSession` start.
const STAND_IN_OWNER: &str = "adamTestStandInOwner";

/// `workflowEntry` as these cases need it. A `createSession` start completes at once so its run
/// can be inspected without a model. A stand-in owner behaves as a native session's inbox does:
/// it runs as `workflowEntry` on this deployment, adopts the `SessionInbox` address admitted with
/// its run (carrying `sessionId` = its run id), and accepts commands until a `reset` retires it.
/// An owner seeded without a session id instead claims a later address with no identity
/// metadata, the only way a native-shaped owner can lack one.
fn register_workflow_entry(engine: &Arc<Engine>) {
    engine
        .registry()
        .register_fn(workflow_entry_workflow_id(), |ctx, input| {
            Box::pin(async move {
                if input.get(STAND_IN_OWNER) != Some(&JsonValue::Bool(true)) {
                    return Ok(JsonValue::Null);
                }
                let token = session_inbox_hook_token(input["token"].as_str().unwrap_or_default());
                let hook = if input["sessionId"].is_string() {
                    ctx.adopt_start_hook(&token, HookPurpose::SessionInbox)?
                } else {
                    ctx.create_hook(adam_workflow::ctx::HookOptions {
                        token: Some(token),
                        purpose: Some(HookPurpose::SessionInbox),
                        is_system: true,
                        ..Default::default()
                    })
                };
                hook.get_conflict().await?;
                loop {
                    let command = hook.next().await?;
                    if command["kind"] == "reset" {
                        return Ok::<JsonValue, WorkflowError>(JsonValue::Null);
                    }
                }
            })
        });
}

/// Starts a stand-in session owner `run_id` claiming `token` and drives it to its park. With a
/// session id (always the run id, as for a native session) the address is admitted with the run.
async fn seed_owner(h: &Harness, run_id: &str, token: &str, session_id: Option<&str>) {
    if let Some(session_id) = session_id {
        assert_eq!(session_id, run_id, "a native session's id is its run id");
    }
    h.engine
        .start(
            &workflow_entry_workflow_id(),
            json!({ STAND_IN_OWNER: true, "token": token, "sessionId": session_id }),
            StartOptions {
                run_id: Some(run_id.to_string()),
                start_hook: session_id.map(|session_id| StartHook {
                    token: session_inbox_hook_token(token),
                    purpose: HookPurpose::SessionInbox,
                    metadata: Some(json!({ SESSION_INBOX_SESSION_ID_METADATA_KEY: session_id })),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("start owner");
    h.engine.drive(run_id).await.expect("drive owner");
}

fn resumed(h: &Harness, logical_token: &str) -> Vec<JsonValue> {
    h.store
        .resumes_of(&session_inbox_hook_token(logical_token))
        .into_iter()
        .filter(|observed| !observed.faulted)
        .filter_map(|observed| observed.payload)
        .collect()
}

fn send(message: &str) -> SessionCommand {
    SessionCommand::Send(
        serde_json::from_value(json!({ "payload": { "message": message } })).unwrap(),
    )
}

/// The wire shape of a command result (each arm serializes as eve's result object).
fn result_json(result: &SessionCommandResult) -> JsonValue {
    match result {
        SessionCommandResult::Send(result) => to_json(result),
        SessionCommandResult::Cancel(result) => to_json(result),
        SessionCommandResult::Compact(result) => to_json(result),
        SessionCommandResult::Clear(result) => to_json(result),
        SessionCommandResult::Reset(result) => to_json(result),
    }
}

fn to_json(value: &impl serde::Serialize) -> JsonValue {
    serde_json::to_value(value).unwrap()
}

/// An accepted send's wire shape without its receipt, after checking the receipt: adam adds a
/// receipt (absent in eve) once the owner's registered metadata proves the accepting session.
fn accepted_send_json(result: &SessionCommandResult) -> JsonValue {
    let mut value = result_json(result);
    let receipt = value
        .as_object_mut()
        .and_then(|object| object.remove("receipt"))
        .expect("an accepted send carries a verified receipt");
    assert_eq!(receipt["sessionId"], value["sessionId"], "{receipt}");
    assert!(
        receipt["receiptId"]
            .as_str()
            .is_some_and(|id| !id.is_empty()),
        "{receipt}"
    );
    value
}

// ---------------------------------------------------------------------------------------------
// workflowEntryReference
// ---------------------------------------------------------------------------------------------

/// "uses the installed eve package identity for the runtime workflow id"
#[test]
fn uses_the_installed_eve_package_identity_for_the_runtime_workflow_id() {
    let base = STABLE_ID_BASE;
    assert_eq!(
        workflow_entry_workflow_id(),
        format!("workflow//{base}//workflowEntry")
    );
    for id in [
        workflow_entry_workflow_id(),
        session_timeout_workflow_id(),
        stable_workflow_id(WORKFLOW_TOOL_RUN_WORKFLOW_NAME),
    ] {
        assert!(!id.contains("/src/execution/"), "{id}");
        assert!(!id.contains('@'), "{id}");
    }
    assert_eq!(
        session_timeout_workflow_id(),
        format!("workflow//{base}//{SESSION_TIMEOUT_WORKFLOW_NAME}")
    );
    assert_eq!(
        activity_collector_workflow_id(),
        format!("workflow//{base}//{ACTIVITY_COLLECTOR_WORKFLOW_NAME}")
    );
    assert_eq!(
        stable_workflow_id(WORKFLOW_TOOL_RUN_WORKFLOW_NAME),
        format!("workflow//{base}//workflowToolRunWorkflow")
    );
}

// ---------------------------------------------------------------------------------------------
// createWorkflowRuntime command dispatch
// ---------------------------------------------------------------------------------------------

const NOT_FOUND_TOKEN: &str = "test:no-such-hook";

/// "preserves the current send command through a continuation alias"
#[tokio::test]
async fn preserves_the_current_send_command_through_a_continuation_alias() {
    let h = harness();
    seed_owner(&h, "owner-run", "test:token", Some("owner-run")).await;
    let command: SendCommand = serde_json::from_value(json!({
        "auth": null,
        "caller": {
            "callId": "call-1",
            "replyTo": { "kind": "hook", "token": "parent-turn" },
            "subagentName": "research",
        },
        "payload": { "message": "hello" },
        "requestId": "req_deliver",
    }))
    .unwrap();

    let result = h
        .runtime
        .dispatch_continuation("test:token", SessionCommand::Send(command.clone()))
        .await
        .unwrap();

    assert_eq!(
        accepted_send_json(&result),
        json!({ "sessionId": "owner-run", "status": "accepted" })
    );
    assert_eq!(
        resumed(&h, "test:token"),
        vec![to_json(&SessionCommand::Send(command))]
    );
}

/// "distinguishes an unclaimed inbox for a %s workflow" (all five statuses)
///
/// Adapted: eve answers `retryable: true` for a pending or running run, because its session
/// claims its inbox only after boot. A native session's address is admitted atomically with its
/// run, so an unclaimed address is never a session still starting: every status is plainly
/// inactive, and nothing is started.
#[tokio::test]
async fn distinguishes_an_unclaimed_inbox_for_a_status_workflow() {
    for status in ["pending", "running", "completed", "failed", "cancelled"] {
        let h = harness();
        let engine = &h.engine;
        match status {
            "pending" => {
                engine
                    .registry()
                    .register_fn("workflow//adam-session-tests//idle", |_ctx, _input| {
                        Box::pin(async { Ok(JsonValue::Null) })
                    });
                engine
                    .start(
                        "workflow//adam-session-tests//idle",
                        JsonValue::Null,
                        StartOptions {
                            run_id: Some("session-1".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
            }
            "running" => support::seed_running_run(engine, "session-1").await,
            "completed" => support::seed_completed_run(engine, "session-1", JsonValue::Null).await,
            "failed" => support::seed_failed_run(engine, "session-1").await,
            _ => support::seed_cancelled_run(engine, "session-1").await,
        }

        let result = h
            .runtime
            .dispatch_session("session-1", send("Hello"))
            .await
            .unwrap();

        assert_eq!(
            result_json(&result),
            json!({ "status": "session_not_active" }),
            "{status}"
        );
        assert_eq!(
            h.engine
                .store()
                .list_runs(adam_workflow::store::ListRunsParams {
                    workflow_name: Some(workflow_entry_workflow_id()),
                    limit: 10,
                    ..Default::default()
                })
                .await
                .unwrap()
                .data
                .len(),
            0,
            "no session is started for {status}"
        );
    }
}

/// A failed status lookup is not authority to retire a still-live session's prompt. The owner's
/// run is read before any command is written, so a live owner whose run cannot be read fails
/// the dispatch without writing, and the same send is accepted once reads recover.
#[tokio::test]
async fn preserves_unknown_run_status_lookup_errors_without_retiring_the_session() {
    let h = harness();
    let token = session_command_hook_token("session-1");
    seed_owner(&h, "session-1", &token, Some("session-1")).await;
    h.store.fail_run_reads("transient status read failure");
    let error = h
        .runtime
        .dispatch_session("session-1", send("answer"))
        .await
        .expect_err("unknown status lookup must remain a failure");
    let Some(adam_session::SessionError::Other(cause)) =
        error.downcast_ref::<adam_session::SessionError>()
    else {
        panic!("native session error must retain its cause: {error}");
    };
    assert!(matches!(cause.downcast_ref::<adam_workflow::WorldError>(),
        Some(adam_workflow::WorldError::Storage(message)) if message == "transient status read failure"));
    assert!(!adam_channel::inactive_prompt::is_unanswerable_response_error(error.as_ref()));
    assert!(resumed(&h, &token).is_empty());

    h.store.disarm();
    let recovered = h
        .runtime
        .dispatch_session("session-1", send("answer"))
        .await
        .unwrap();
    assert_eq!(
        accepted_send_json(&recovered),
        json!({"sessionId":"session-1", "status":"accepted"})
    );
    assert_eq!(resumed(&h, &token).len(), 1);

    // Actual out-of-band native cancellation remains authoritative terminal state.
    h.engine.cancel_run("session-1", None).await.unwrap();
    let cancelled = h
        .runtime
        .dispatch_session("session-1", send("answer"))
        .await
        .unwrap();
    assert_eq!(
        result_json(&cancelled),
        json!({"status":"session_not_active"})
    );

    h.engine
        .store()
        .purge_run("session-1", h.engine.now())
        .await
        .unwrap();
    let expired = h
        .runtime
        .dispatch_session("session-1", send("answer"))
        .await
        .unwrap();
    assert_eq!(
        result_json(&expired),
        json!({"status":"session_not_active"})
    );

    let missing = h
        .runtime
        .dispatch_session("never-existed", send("answer"))
        .await
        .unwrap();
    assert_eq!(
        result_json(&missing),
        json!({"status":"session_not_active"})
    );
    assert_eq!(
        h.store
            .log()
            .iter()
            .filter(|entry| entry.kind == "hook_received")
            .count(),
        1,
        "only the recovered send was written"
    );
}

/// "dispatches commands through the stable session inbox"
#[tokio::test]
async fn dispatches_commands_through_the_stable_session_inbox() {
    let h = harness();
    let token = session_command_hook_token("session-1");
    seed_owner(&h, "session-1", &token, Some("session-1")).await;

    let result = h
        .runtime
        .dispatch_session("session-1", SessionCommand::Clear)
        .await
        .unwrap();

    assert_eq!(
        result_json(&result),
        json!({ "sessionId": "session-1", "status": "accepted" })
    );
    assert_eq!(resumed(&h, &token), vec![json!({ "kind": "clear" })]);
}

/// "does not report an accepted command as missing when metadata hydration fails"
///
/// Adapted: eve writes first and then finds it cannot name the accepting session. adam proves
/// the owner's session identity from its registered hook before writing, so an owner without
/// one is refused with an error (never reported as a missing session) and nothing is written.
#[tokio::test]
async fn refuses_an_owner_whose_session_identity_cannot_be_proved_before_writing() {
    let h = harness();
    seed_owner(&h, "owner", "alias", None).await;

    let error = h
        .runtime
        .dispatch_continuation("alias", send("once"))
        .await
        .expect_err("identity cannot be resolved");

    assert!(error.to_string().contains("session ID"), "{error}");
    assert!(resumed(&h, "alias").is_empty());
}

/// "preserves the delivery payload through the stable session inbox"
#[tokio::test]
async fn preserves_the_delivery_payload_through_the_stable_session_inbox() {
    let h = harness();
    let token = session_command_hook_token("session-1");
    seed_owner(&h, "session-1", &token, Some("session-1")).await;

    let result = h
        .runtime
        .dispatch_session("session-1", send("hello"))
        .await
        .unwrap();

    assert_eq!(
        accepted_send_json(&result),
        json!({ "sessionId": "session-1", "status": "accepted" })
    );
    assert_eq!(
        resumed(&h, &token),
        vec![json!({ "kind": "send", "payload": { "message": "hello" } })]
    );
}

/// "acknowledges the exact delivery accepted by the session inbox"
#[tokio::test]
async fn acknowledges_the_exact_delivery_accepted_by_the_session_inbox() {
    let h = harness();
    let token = session_command_hook_token("session-1");
    seed_owner(&h, "session-1", &token, Some("session-1")).await;
    let delivery = json!({
        "channelKind": "eve",
        "channelName": "eve",
        "deliveryId": "accepted-delivery",
    });
    let command: SendCommand = serde_json::from_value(json!({
        "payload": { "message": "hello" },
        "delivery": delivery,
    }))
    .unwrap();

    let result = h
        .runtime
        .dispatch_session("session-1", SessionCommand::Send(command))
        .await
        .unwrap();

    assert_eq!(
        accepted_send_json(&result),
        json!({
            "sessionId": "session-1",
            "status": "accepted",
            "deliveryId": "accepted-delivery",
        })
    );
    assert_eq!(resumed(&h, &token)[0]["delivery"], delivery);
}

/// "maps a missing $command.kind target to $status"
#[tokio::test]
async fn maps_a_missing_command_kind_target_to_status() {
    let h = harness();
    let cases = [
        (send(""), "session_not_active"),
        (SessionCommand::Compact, "no_active_session"),
        (SessionCommand::Clear, "no_active_session"),
        (
            SessionCommand::Reset(ResetCommand::default()),
            "no_active_session",
        ),
    ];
    for (command, status) in cases {
        let result = h
            .runtime
            .dispatch_continuation(NOT_FOUND_TOKEN, command)
            .await
            .unwrap();
        assert_eq!(result_json(&result), json!({ "status": status }));
    }
}

/// "re-throws unexpected errors from `resumeHook`"
#[tokio::test]
async fn re_throws_unexpected_errors_from_resumehook() {
    let h = harness();
    seed_owner(&h, "owner", NOT_FOUND_TOKEN, Some("owner")).await;
    h.store
        .fail_when("transient backing-store outage", |observed| {
            observed.kind == "hook_received"
        });

    let error = h
        .runtime
        .dispatch_continuation(NOT_FOUND_TOKEN, SessionCommand::Compact)
        .await
        .expect_err("the storage failure propagates");

    assert!(
        error.to_string().contains("transient backing-store outage"),
        "{error}"
    );
}

/// "dispatches guarded cancellation through the stable inbox"
#[tokio::test]
async fn dispatches_guarded_cancellation_through_the_stable_inbox() {
    let h = harness();
    let token = session_command_hook_token("session-1");
    seed_owner(&h, "session-1", &token, Some("session-1")).await;

    let result = h
        .runtime
        .dispatch_session(
            "session-1",
            SessionCommand::Cancel(CancelCommand {
                turn_id: Some("turn-2".into()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    assert_eq!(
        result_json(&result),
        json!({ "sessionId": "session-1", "status": "accepted" })
    );
    assert_eq!(
        resumed(&h, &token),
        vec![json!({ "kind": "cancel", "turnId": "turn-2" })]
    );
}

/// "maps missing and terminal targets to 'no_active_turn'"
#[tokio::test]
async fn maps_missing_and_terminal_targets_to_no_active_turn() {
    let h = harness();
    // A missing inbox hook.
    let missing = h
        .runtime
        .dispatch_session(
            "session-1",
            SessionCommand::Cancel(CancelCommand::default()),
        )
        .await
        .unwrap();
    assert_eq!(result_json(&missing), json!({ "status": "no_active_turn" }));

    // A terminal owner: its inbox was released when it completed.
    let token = session_command_hook_token("session-2");
    seed_owner(&h, "session-2", &token, Some("session-2")).await;
    h.engine
        .resume_hook(
            &session_inbox_hook_token(&token),
            json!({ "kind": "reset" }),
        )
        .await
        .unwrap();
    h.engine.drive("session-2").await.unwrap();
    let terminal = h
        .runtime
        .dispatch_session(
            "session-2",
            SessionCommand::Cancel(CancelCommand::default()),
        )
        .await
        .unwrap();
    assert_eq!(
        result_json(&terminal),
        json!({ "status": "no_active_turn" })
    );
}

/// "rethrows unexpected runtime failures"
#[tokio::test]
async fn rethrows_unexpected_runtime_failures() {
    let h = harness();
    let token = session_command_hook_token("session-1");
    seed_owner(&h, "session-1", &token, Some("session-1")).await;
    h.store
        .fail_when("transient backing-store outage", |observed| {
            observed.kind == "hook_received"
        });

    let error = h
        .runtime
        .dispatch_session(
            "session-1",
            SessionCommand::Cancel(CancelCommand::default()),
        )
        .await
        .expect_err("the storage failure propagates");

    assert!(
        error.to_string().contains("transient backing-store outage"),
        "{error}"
    );
}

/// "waits for reset to release the stable command inbox"
#[tokio::test]
async fn waits_for_reset_to_release_the_stable_command_inbox() {
    let h = harness();
    seed_owner(&h, "session-1", "eve:token", Some("session-1")).await;
    let reset = SessionCommand::Reset(ResetCommand {
        reason: Some("User requested /new".into()),
    });

    let dispatch = {
        let runtime = h.runtime.clone();
        tokio::spawn(async move { runtime.dispatch_continuation("eve:token", reset).await })
    };
    // Let the owner observe the reset and release its inbox while the dispatch waits on it.
    let mut result = None;
    for _ in 0..200 {
        h.engine.drive("session-1").await.unwrap();
        if dispatch.is_finished() {
            result = Some(dispatch.await.unwrap().unwrap());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let result = result.expect("the reset settles once the inbox is released");
    assert_eq!(
        result_json(&result),
        json!({ "previousSessionId": "session-1", "status": "reset" })
    );
    assert_eq!(
        resumed(&h, "eve:token"),
        vec![json!({ "kind": "reset", "reason": "User requested /new" })]
    );
    assert!(
        h.engine
            .get_hook_by_token(&session_inbox_hook_token("eve:token"))
            .await
            .is_err(),
        "the addressed inbox is released"
    );
}

// ---------------------------------------------------------------------------------------------
// createWorkflowRuntime#resolveContinuation
// ---------------------------------------------------------------------------------------------

/// "returns the owning session id from the hook lookup"
#[tokio::test]
async fn returns_the_owning_session_id_from_the_hook_lookup() {
    let h = harness();
    seed_owner(&h, "owner-session", "test:token", Some("owner-session")).await;

    let resolved = h.runtime.resolve_continuation("test:token").await.unwrap();

    assert_eq!(
        resolved.map(|r| r.session_id).as_deref(),
        Some("owner-session")
    );
}

/// "returns undefined for an unknown token"
#[tokio::test]
async fn returns_undefined_for_an_unknown_token() {
    let h = harness();
    assert!(
        h.runtime
            .resolve_continuation("test:token")
            .await
            .unwrap()
            .is_none()
    );
}

/// "rethrows unexpected lookup failures"
#[tokio::test]
async fn rethrows_unexpected_lookup_failures() {
    let h = harness();
    h.store.fail_hook_reads("transient backing-store outage");

    let error = h
        .runtime
        .resolve_continuation("test:token")
        .await
        .expect_err("the lookup failure propagates");

    assert!(
        error.to_string().contains("transient backing-store outage"),
        "{error}"
    );
}

// ---------------------------------------------------------------------------------------------
// createWorkflowRuntime#createSession
// ---------------------------------------------------------------------------------------------

fn run_input(message: &str, mode: RunMode) -> RunInput {
    RunInput::new(
        ChannelAdapter::bare("http"),
        None,
        RunInputMessage {
            message: Some(UserContent::text(message)),
            ..Default::default()
        },
        mode,
    )
}

/// What `start(workflowEntryReference, [input], options)` recorded: the one entry run.
async fn started_entry(h: &Harness) -> adam_workflow::WorkflowRun {
    let runs = h
        .engine
        .store()
        .list_runs(adam_workflow::store::ListRunsParams {
            workflow_name: Some(workflow_entry_workflow_id()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .data;
    assert_eq!(runs.len(), 1, "exactly one workflowEntry start");
    runs.into_iter().next().unwrap()
}

fn attributes(run: &adam_workflow::WorkflowRun) -> JsonValue {
    to_json(&run.attributes)
}

/// "starts workflowEntry on the deployment accepting the request"
#[tokio::test]
async fn starts_workflowentry_on_the_deployment_accepting_the_request() {
    install_bundle().await;
    let h = harness();

    h.runtime
        .create_session(run_input("hello", RunMode::Task))
        .await
        .unwrap();

    let run = started_entry(&h).await;
    assert_eq!(run.deployment_id, "dpl_current");
    assert_eq!(run.input["ownerDeploymentId"], "dpl_current");
    assert_eq!(run.input["input"], json!({ "message": "hello" }));
    let context = &run.input["serializedContext"];
    assert!(context["eve.bundle"].is_object(), "{context}");
    assert_eq!(context["eve.channel"]["kind"], "http");
    assert_eq!(context["eve.channel"]["state"], json!({}));
    assert_eq!(context["eve.mode"], "task");
    assert_ne!(context["eve.otelTraceEnabled"], json!(true));
    assert_eq!(
        attributes(&run),
        json!({
            "$eve.is_otel_trace_enabled": "false",
            "$eve.is_trace_content_visible": "false",
            "$eve.title": "hello",
            "$eve.trigger": "http",
            "$eve.type": "session",
            // Untraced runs keep no terminal history (adam's trace-derived run retention).
            "$retention": "0",
        })
    );
}

/// "returns without waiting for the stable command inbox"
#[tokio::test]
async fn returns_without_waiting_for_the_stable_command_inbox() {
    install_bundle().await;
    let h = harness();

    let handle = h
        .runtime
        .create_session(run_input("hello", RunMode::Conversation))
        .await
        .unwrap();

    // The stub entry never claims an inbox; creation still resolves with the started run.
    assert_eq!(handle.session_id, started_entry(&h).await.run_id);
}

/// "returns an MCP invocation without checking continuation ownership"
#[tokio::test]
async fn returns_an_mcp_invocation_without_checking_continuation_ownership() {
    install_bundle().await;
    let h = harness();
    let input = RunInput {
        continuation_token: Some("invocation:token".into()),
        external_invocation: Some(ExternalInvocation {
            request_fingerprint: None,
            continuation_token: "invocation:token".into(),
            owner_key: "owner".into(),
        }),
        ..run_input("hello", RunMode::Task)
    };

    let handle = h.runtime.create_session(input).await.unwrap();

    assert_eq!(handle.session_id, started_entry(&h).await.run_id);
}

/// "passes a channel's losing-candidate delivery to the workflow"
#[tokio::test]
async fn passes_a_channel_s_losing_candidate_delivery_to_the_workflow() {
    install_bundle().await;
    let h = harness();
    let conflict: SendCommand = serde_json::from_value(json!({
        "auth": null,
        "payload": { "message": "hello" },
    }))
    .unwrap();
    let input = RunInput {
        continuation_token: Some("slack:thread".into()),
        continuation_conflict_command: Some(conflict.clone()),
        ..run_input("hello", RunMode::Conversation)
    };

    h.runtime.create_session(input).await.unwrap();

    let run = started_entry(&h).await;
    let mut expected = to_json(&conflict);
    expected
        .as_object_mut()
        .unwrap()
        .insert("kind".into(), json!("send"));
    let recorded = &run.input["continuationConflictCommand"];
    assert_eq!(recorded["payload"], expected["payload"]);
    assert_eq!(recorded["auth"], JsonValue::Null);
}

/// "stores an explicit title alongside the trace-content policy"
#[tokio::test]
async fn stores_an_explicit_title_alongside_the_trace_content_policy() {
    install_bundle().await;
    let h = harness();
    let message = "<slack_message>\n<content>ship it</content>\n</slack_message>";
    let input = RunInput {
        title: Some("ship it".into()),
        ..run_input(message, RunMode::Conversation)
    };

    h.runtime.create_session(input).await.unwrap();

    let run = started_entry(&h).await;
    assert_eq!(run.input["input"]["message"], message);
    let attributes = attributes(&run);
    assert_eq!(attributes["$eve.is_trace_content_visible"], "false");
    assert_eq!(attributes["$eve.is_otel_trace_enabled"], "false");
    assert_eq!(attributes["$eve.title"], "ship it");
    assert_eq!(
        run.input["serializedContext"]["eve.sessionTitle"],
        "ship it"
    );
}

/// "passes the configured session timeout to the durable workflow"
#[tokio::test]
async fn passes_the_configured_session_timeout_to_the_durable_workflow() {
    install_bundle().await;
    let h = harness();

    h.runtime
        .create_session(run_input("hello", RunMode::Conversation))
        .await
        .unwrap();

    let run = started_entry(&h).await;
    assert_eq!(run.input["input"], json!({ "message": "hello" }));
    assert_eq!(
        run.input["sessionTimeoutMs"],
        json!(BUNDLED_SESSION_TIMEOUT_MS)
    );
}

/// "serializes the selected dynamic subagent config for the child workflow"
#[tokio::test]
async fn serializes_the_selected_dynamic_subagent_config_for_the_child_workflow() {
    install_bundle().await;
    let h = harness();
    let config = json!({
        "description": "Perform deep research.",
        "limits": { "sessionTimeoutMs": 120_000 },
        "model": to_json(&model_reference("anthropic/claude-opus-4.6")),
    });
    let runtime = h
        .runtime
        .with_dynamic_subagent_agent_config(Some(serde_json::from_value(config.clone()).unwrap()));

    runtime
        .create_session(run_input("research this", RunMode::Task))
        .await
        .unwrap();

    let run = started_entry(&h).await;
    let recorded = &run.input["serializedContext"]["eve.dynamicSubagentAgentConfig"];
    assert_eq!(recorded["description"], config["description"]);
    assert_eq!(recorded["limits"], config["limits"]);
    assert_eq!(recorded["model"]["id"], config["model"]["id"]);
    assert_eq!(run.input["sessionTimeoutMs"], json!(120_000));
}

/// "serializes the channel request id into workflow context"
#[tokio::test]
async fn serializes_the_channel_request_id_into_workflow_context() {
    install_bundle().await;
    let h = harness();
    let input = RunInput {
        request_id: Some("req_run".into()),
        ..run_input("hello", RunMode::Task)
    };

    h.runtime.create_session(input).await.unwrap();

    let run = started_entry(&h).await;
    assert_eq!(run.input["ownerDeploymentId"], "dpl_current");
    assert_eq!(
        run.input["serializedContext"]["eve.channelRequestId"],
        "req_run"
    );
    assert_eq!(
        attributes(&run),
        json!({
            "$eve.channel_request_id": "req_run",
            "$eve.is_otel_trace_enabled": "false",
            "$eve.is_trace_content_visible": "false",
            "$eve.title": "hello",
            "$eve.trigger": "http",
            "$eve.type": "session",
            // Untraced runs keep no terminal history (adam's trace-derived run retention).
            "$retention": "0",
        })
    );
}

/// "seeds subagent lineage attributes when starting a delegated session"
///
/// eve resolves the bundle for node `researcher`; this binary bundles only the root agent, so
/// `$eve.subagent` names the root node here.
#[tokio::test]
async fn seeds_subagent_lineage_attributes_when_starting_a_delegated_session() {
    install_bundle().await;
    let h = harness();
    let input = RunInput {
        continuation_token: Some("subagent:parent-session:call-1".into()),
        parent: Some(
            serde_json::from_value(json!({
                "callId": "call-1",
                "rootSessionId": "root-session",
                "sessionId": "parent-session",
                "turn": { "id": "turn-1", "sequence": 1 },
            }))
            .unwrap(),
        ),
        ..RunInput::new(
            ChannelAdapter::bare("subagent"),
            None,
            RunInputMessage {
                message: Some(UserContent::text("research this")),
                ..Default::default()
            },
            RunMode::Task,
        )
    };

    h.runtime.create_session(input).await.unwrap();

    let run = started_entry(&h).await;
    assert_eq!(run.deployment_id, "dpl_current");
    let attributes = attributes(&run);
    for (key, value) in [
        ("$eve.is_otel_trace_enabled", "false"),
        ("$eve.parent", "parent-session"),
        ("$eve.parent_call", "call-1"),
        ("$eve.parent_turn", "turn-1"),
        ("$eve.root", "root-session"),
        ("$eve.is_trace_content_visible", "false"),
        ("$eve.trigger", "subagent"),
        ("$eve.type", "subagent"),
    ] {
        assert_eq!(attributes[key], value, "{key}: {attributes}");
    }
    assert!(attributes["$eve.subagent"].is_string(), "{attributes}");
    assert!(attributes.get("$eve.title").is_none(), "{attributes}");
}

/// "passes explicit task ownership to the durable session workflow"
#[tokio::test]
async fn passes_explicit_task_ownership_to_the_durable_session_workflow() {
    install_bundle().await;
    let h = harness();
    let input = RunInput {
        task_id: Some("task-1".into()),
        ..RunInput::new(
            ChannelAdapter {
                state: json!({ "parentContinuationToken": "opaque-reply-hook" })
                    .as_object()
                    .cloned(),
                ..ChannelAdapter::bare("subagent")
            },
            None,
            RunInputMessage {
                message: Some(UserContent::text("research this")),
                ..Default::default()
            },
            RunMode::Conversation,
        )
    };

    h.runtime.create_session(input).await.unwrap();

    assert_eq!(started_entry(&h).await.input["taskId"], "task-1");
}

/// "lets the Workflow world provide its current deployment when Vercel has no id"
#[tokio::test]
async fn lets_the_workflow_world_provide_its_current_deployment_when_vercel_has_no_id() {
    install_bundle().await;
    let h = harness();

    h.runtime
        .create_session(run_input("hello", RunMode::Task))
        .await
        .unwrap();

    let run = started_entry(&h).await;
    assert_eq!(run.deployment_id, h.engine.deployment_id());
    assert_eq!(run.input["ownerDeploymentId"], h.engine.deployment_id());
}

/// "does not open the workflow event stream until the events stream is read"
#[tokio::test]
async fn does_not_open_the_workflow_event_stream_until_the_events_stream_is_read() {
    install_bundle().await;
    let h = harness();

    let handle = h
        .runtime
        .create_session(run_input("hello", RunMode::Task))
        .await
        .unwrap();
    // Written only after the handle exists: a stream opened eagerly at creation would have
    // snapshotted nothing.
    h.engine
        .store()
        .stream_write(
            &handle.session_id,
            &adam_workflow::stream_name(None),
            vec![Bytes::from_static(
                b"{\"type\":\"session.started\",\"data\":{},\"meta\":{\"at\":\"2026-09-02T00:00:00.000Z\",\"id\":\"evt-1\"}}\n",
            )],
        )
        .await
        .unwrap();

    let mut events = handle.events;
    let event = events.next().await.expect("one event").expect("parses");
    assert_eq!(to_json(&event)["type"], "session.started");
}

/// "normalizes persisted v24 appends before exposing a current event stream"
#[tokio::test]
async fn normalizes_persisted_v24_appends_before_exposing_a_current_event_stream() {
    let h = harness();
    support::seed_running_run(&h.engine, "owner-run").await;
    let legacy = json!({
        "data": {
            "messageDelta": "lo",
            "messageSoFar": "Hello",
            "sequence": 2,
            "stepIndex": 0,
            "turnId": "turn-1",
        },
        "meta": { "at": "2026-09-02T00:00:00.000Z", "id": "evt-v24" },
        "type": "message.appended",
    });
    h.engine
        .store()
        .stream_write(
            "owner-run",
            &adam_workflow::stream_name(None),
            vec![Bytes::from(format!("{legacy}\n"))],
        )
        .await
        .unwrap();

    let mut stream = h
        .runtime
        .get_event_stream("owner-run", GetEventStreamOptions::default())
        .await
        .unwrap();
    let event = stream.next().await.expect("one event").expect("parses");

    assert_eq!(
        to_json(&event),
        json!({
            "data": {
                "messageDelta": "lo",
                "sequence": 2,
                "stepIndex": 0,
                "turnId": "turn-1",
            },
            "meta": legacy["meta"],
            "type": "message.appended",
        })
    );
}

// ---------------------------------------------------------------------------------------------
// createWorkflowRuntime#createSession: the root activity collector
// ---------------------------------------------------------------------------------------------

struct StatusRenderer;

impl adam_channel::activity_renderer::ChannelActivityRenderer for StatusRenderer {
    fn id(&self) -> &str {
        "status"
    }
    fn render(
        &self,
        _input: adam_channel::activity_renderer::ActivityRenderInput,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_channel::BoxError>> {
        Box::pin(async { Ok(JsonValue::Null) })
    }
}

/// eve's `activityAdapter()`: a Slack-kind adapter carrying one activity renderer.
fn activity_input(message: &str) -> RunInput {
    let mut adapter = ChannelAdapter::bare("slack");
    adam_channel::activity_renderer::attach_channel_activity_presentation(
        &mut adapter,
        adam_channel::activity_renderer::ChannelActivityPresentation {
            destination: Arc::new(|_| serde_json::Map::new()),
            renderers: vec![Arc::new(StatusRenderer)],
        },
    );
    RunInput::new(
        adapter,
        None,
        RunInputMessage {
            message: Some(UserContent::text(message)),
            ..Default::default()
        },
        RunMode::Conversation,
    )
}

async fn runs_of(h: &Harness, workflow_name: String) -> Vec<adam_workflow::WorkflowRun> {
    h.engine
        .store()
        .list_runs(adam_workflow::store::ListRunsParams {
            workflow_name: Some(workflow_name),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .data
}

/// Fails the `nth` (0-based) run creation the store sees.
fn fail_run_creation(h: &Harness, nth: usize, message: &str) {
    let seen = std::sync::atomic::AtomicUsize::new(0);
    h.store.fail_when(message, move |observed| {
        observed.kind == "run_created"
            && seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == nth
    });
}

/// The collector launch a root session was admitted with. adam starts the collector inside the
/// admitted session rather than at ingress, so a session start that fails never leaves one behind.
fn admitted_collector_start(entry: &adam_workflow::WorkflowRun) -> &JsonValue {
    let launch = &entry.input["activityCollectorStart"];
    assert!(launch.is_object(), "{}", entry.input);
    launch
}

/// "starts one collector and injects its opaque sink for a root channel with renderers"
///
/// Adapted: the one collector is admitted with the session (and started by it, see
/// `a_session_whose_collector_cannot_start_runs_without_activity` in `session_runtime.rs`), not
/// started at ingress.
#[tokio::test]
async fn starts_one_collector_and_injects_its_opaque_sink_for_a_root_channel_with_renderers() {
    install_bundle().await;
    let h = harness();

    h.runtime
        .create_session(activity_input("hello"))
        .await
        .unwrap();

    assert!(
        runs_of(&h, activity_collector_workflow_id())
            .await
            .is_empty()
    );
    let entry = started_entry(&h).await;
    let launch = admitted_collector_start(&entry);
    assert_eq!(launch["deploymentId"], "dpl_current");
    assert_eq!(entry.input["activityCollectorRunId"], launch["runId"]);
    let token = launch["input"]["token"].as_str().expect("a token");
    assert_eq!(token.len(), 43);
    assert!(launch["input"]["serializedContext"].is_object());
    let sink_url = entry.input["serializedContext"]["eve.activityObserver"]["sink"]["url"]
        .as_str()
        .expect("an activity sink")
        .to_string();
    assert!(
        sink_url.ends_with(&format!("/eve/v1/activity/{token}")),
        "{sink_url}"
    );
    assert_eq!(
        entry.input["serializedContext"]["eve.activityObserver"]["sink"]["version"],
        1
    );
}

/// "uses independent collector retention when session timeout is disabled"
#[tokio::test]
async fn uses_independent_collector_retention_when_session_timeout_is_disabled() {
    install_bundle().await;
    let h = harness();
    let runtime = SessionRuntime::new(
        h.engine.clone(),
        SessionRuntimeConfig {
            session_timeout_ms: Some(None),
            ..SessionRuntimeConfig::default()
        },
    );

    runtime
        .create_session(activity_input("hello"))
        .await
        .unwrap();

    let entry = started_entry(&h).await;
    let expires_at: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(admitted_collector_start(&entry)["input"]["expiresAt"].clone())
            .unwrap();
    let retention = expires_at - entry.created_at;
    assert!(
        (retention - chrono::Duration::hours(24))
            .num_seconds()
            .abs()
            < 60,
        "{retention}"
    );
    assert!(entry.input["sessionTimeoutMs"].is_null(), "{}", entry.input);
}

// "starts the root without activity when collector launch fails" now runs on a real session:
// `a_session_whose_collector_cannot_start_runs_without_activity` in `session_runtime.rs`.

/// "cancels the collector when root workflow startup fails"
///
/// Adapted: the collector is started only by the admitted session, so a root start that fails
/// leaves no collector to cancel.
#[tokio::test]
async fn leaves_no_collector_when_root_workflow_startup_fails() {
    install_bundle().await;
    let h = harness();
    fail_run_creation(&h, 0, "root start failed");

    let error = h
        .runtime
        .create_session(activity_input("hello"))
        .await
        .expect_err("root start fails");
    assert!(error.to_string().contains("root start failed"), "{error}");

    assert!(
        runs_of(&h, activity_collector_workflow_id())
            .await
            .is_empty()
    );
    let created: Vec<_> = h
        .store
        .log()
        .into_iter()
        .filter(|observed| observed.kind == "run_created")
        .collect();
    assert_eq!(created.len(), 1, "only the failed root start: {created:?}");
    assert!(created[0].faulted);
}

/// "does not inspect continuation ownership after accepting a root candidate"
#[tokio::test]
async fn does_not_inspect_continuation_ownership_after_accepting_a_root_candidate() {
    install_bundle().await;
    let h = harness();
    let mut input = activity_input("hello");
    input.continuation_token = Some("slack:thread".into());

    let handle = h.runtime.create_session(input).await.unwrap();

    assert_eq!(handle.session_id, started_entry(&h).await.run_id);
    let log = h.store.log();
    assert!(
        log.iter().all(|observed| observed.kind != "run_cancelled"),
        "{log:?}"
    );
}

// Native ingress failures retain their original types while only a redacted diagnostic is logged.
mod capability_diagnostics {
    use super::*;
    use std::collections::BTreeMap;
    type Events = Arc<parking_lot::Mutex<Vec<BTreeMap<String, String>>>>;
    struct Visitor<'a>(&'a mut BTreeMap<String, String>);
    impl tracing::field::Visit for Visitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().into(), value.into());
        }
    }
    struct Capture(Events);

    /// Installs the capture process-wide, once. A thread-scoped subscriber races with other
    /// cases in this binary that reach the same log callsites first and cache them as disabled.
    fn capture() -> Events {
        static EVENTS: std::sync::OnceLock<Events> = std::sync::OnceLock::new();
        EVENTS
            .get_or_init(|| {
                let events = Events::default();
                tracing::subscriber::set_global_default(Capture(events.clone()))
                    .expect("no other global subscriber in this test binary");
                events
            })
            .clone()
    }
    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut Visitor(&mut fields));
            self.0.lock().push(fields);
        }
    }

    #[tokio::test]
    async fn create_lookup_and_dispatch_log_no_known_capability_and_preserve_original_failures() {
        install_bundle().await;
        let token = "test:capability/秘密";
        let encoded = "test%3Acapability%2F%E7%A7%98%E5%AF%86";
        let physical = session_inbox_hook_token(token);
        let encoded_physical = format!("eve%3Ainbox%3Av1%3A{encoded}");
        let parent = "parent:bound/separate";
        let observer_token = "observer:bound/token-01234567890123456789";
        let observer_url = format!(
            "https://agent.example{}",
            adam_protocol::routes::create_eve_activity_route_path(observer_token)
        );
        for operation in [
            "create",
            "subagent-create",
            "observer-create",
            "activity-create",
            "lookup",
            "dispatch",
        ] {
            let mut known = vec![
                token.to_string(),
                encoded.to_string(),
                physical.clone(),
                encoded_physical.clone(),
            ];
            if operation == "subagent-create" {
                known.extend([
                    parent.to_string(),
                    adam_protocol::routes::encode_uri_component(parent),
                ]);
            }
            if operation == "observer-create" {
                known.extend([
                    observer_token.to_string(),
                    adam_protocol::routes::encode_uri_component(observer_token),
                    observer_url.clone(),
                    adam_protocol::routes::encode_uri_component(&observer_url),
                ]);
            }
            let failure = format!("backing-store outage for {}", known.join(" "));
            let h = harness();
            if operation == "dispatch" {
                seed_owner(
                    &h,
                    "private-test-session",
                    token,
                    Some("private-test-session"),
                )
                .await;
            }
            let events = capture();
            events.lock().clear();
            let error = match operation {
                "create" | "subagent-create" | "observer-create" | "activity-create" => {
                    h.store
                        .fail_when(failure.clone(), |event| event.kind == "run_created");
                    let mut input = if operation == "activity-create" {
                        activity_input("hello")
                    } else {
                        run_input("hello", RunMode::Conversation)
                    };
                    input.continuation_token = Some(token.into());
                    if operation == "subagent-create" {
                        input.adapter = ChannelAdapter::bare("subagent");
                        input.adapter.state = Some(
                            json!({
                                "parentContinuationToken": parent,
                                "callId": "private-parent-call",
                                "parentSessionId": "private-parent-session",
                                "subagentName": "research",
                            })
                            .as_object()
                            .unwrap()
                            .clone(),
                        );
                    }
                    if operation == "observer-create" {
                        input.activity_observer = Some(
                            serde_json::from_value(
                                json!({"sink":{"url": observer_url,"version":1}}),
                            )
                            .unwrap(),
                        );
                    }
                    match h.runtime.create_session(input).await {
                        Err(error) => error,
                        Ok(_) => panic!("start must fail before commit"),
                    }
                }
                "lookup" => {
                    h.store.fail_hook_reads(failure.clone());
                    h.runtime.resolve_continuation(token).await.unwrap_err()
                }
                _ => {
                    h.store
                        .fail_when(failure.clone(), |event| event.kind == "hook_received");
                    h.runtime
                        .dispatch_continuation(token, send("hello"))
                        .await
                        .unwrap_err()
                }
            };
            assert!(
                error.to_string().contains(token),
                "original error is returned for retry/classification"
            );
            assert!(
                error
                    .downcast_ref::<adam_session::error::SessionError>()
                    .is_some()
            );
            let logs = events.lock();
            // The activity collector now starts inside the admitted session, so an
            // activity-rendering start that fails at ingress fails as the root run's start; its
            // freshly minted sink token must be redacted like any other capability.
            let expected = match operation {
                "create" | "subagent-create" | "observer-create" | "activity-create" => {
                    "failed to start workflow run"
                }
                "lookup" => "failed to resolve session by continuation token",
                _ => "failed to dispatch session command",
            };
            let diagnostic = logs
                .iter()
                .find(|event| {
                    event
                        .get("message")
                        .is_some_and(|message| message == expected)
                        && event
                            .get("error")
                            .is_some_and(|error| error.contains("backing-store outage for "))
                })
                .unwrap_or_else(|| panic!("{operation}: actual transport failure diagnostic"));
            assert!(!diagnostic["error_id"].is_empty());
            assert!(diagnostic["error"].contains("backing-store outage"));
            assert!(diagnostic["error_detail"].contains("[redacted]"));
            if operation == "dispatch" {
                assert_eq!(diagnostic["command"], "send");
            }
            let text = format!("{logs:?}");
            if operation == "activity-create" {
                let sink = h
                    .store
                    .log()
                    .iter()
                    .filter(|event| event.kind == "run_created")
                    .find_map(|event| {
                        event.payload.as_ref()?["serializedContext"]["eve.activityObserver"]["sink"]
                            ["url"]
                            .as_str()
                            .map(str::to_owned)
                    })
                    .expect("the failed start carried its activity sink");
                let sink_token = sink.rsplit('/').next().unwrap().to_string();
                assert_eq!(sink_token.len(), 43, "{sink}");
                known.extend([sink, sink_token]);
            }
            for capability in &known {
                assert!(
                    !text.contains(capability),
                    "{operation} diagnostic leaked known capability"
                );
            }
            drop(logs);
            let observed = h.store.log();
            if operation == "subagent-create" {
                assert!(
                    error.to_string().contains(parent),
                    "original parent capability stays in returned error"
                );
                assert!(
                    observed
                        .iter()
                        .filter_map(|event| event.payload.as_ref())
                        .any(|payload| payload.to_string().contains(parent)),
                    "wire input retains exact parent token"
                );
            }
            if operation == "observer-create" {
                assert!(error.to_string().contains(observer_token));
                assert!(
                    observed
                        .iter()
                        .filter_map(|event| event.payload.as_ref())
                        .any(|payload| payload.to_string().contains(&observer_url)),
                    "wire input retains observer URL"
                );
            }
            h.store.disarm();
        }
    }
}
