//! Port of eve's `execution/workflow-runtime.test.ts` against [`SessionRuntime`].
//!
//! eve mocks `@workflow/core/runtime` (`start`, `resumeHook`, `getHookByToken`, `getRun`) and
//! asserts on the recorded calls. adam's engine has no such seam, so these cases run a real
//! in-memory [`adam_workflow::Engine`] behind an [`ObservedStore`]: a `resumeHook` call is the
//! store's `hook_received` append for that token, a `start` call is the run the store now holds
//! (its input and attributes), and an injected storage fault stands in for an unexpected
//! backing-store rejection. Inbox owners are small stub workflows that claim the tokens a real
//! session would (with the same `sessionId` metadata), and `workflowEntry` itself is a stub that
//! completes at once so `createSession` can be inspected without running a model.
//!
//! Not ported, with reasons:
//! - "detaches Workflow telemetry only from marked agent contexts": adam's `Engine::start` never
//!   reads the ambient OTel context, so there is no parent to detach.
//! - `session owner starts` (2 cases: "rejects non-exact deployment selectors", "starts a
//!   successor on the accepted deployment with the original stream"): the `session/handoff*`
//!   family is intentionally absent from adam (see the crate docs).
//! - `waitForCommandHookOwner` (2 cases): adam has no metadata-free owner lookup; command owners
//!   are resolved through `resume_session_inbox` / `wait_for_task_command_owner`.
//! - The activity-collector `createSession` cases (5: "starts one collector and injects its opaque
//!   sink…", "uses independent collector retention…", "starts the root without activity when
//!   collector launch fails", "cancels the collector when root workflow startup fails", "does not
//!   inspect continuation ownership after accepting a root candidate"): adam starts the collector
//!   from inside the session entry workflow (`session::entry`), not from `createSession`.
//! - `createSession trace seed allocation` (6 cases): adam allocates the session trace seed in
//!   `adam-instrumentation-runtime`'s session init inside the run, not at ingress.
//! - "maps missing and terminal targets to 'no_active_turn'" covers adam's
//!   `HookNotFound`/`RunNotFound`/`RunExpired` mapping through a missing hook and a completed
//!   owner; `EntityConflictError` has no adam counterpart on the resume path.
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
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::session_inbox::address::{
    SESSION_INBOX_SESSION_ID_METADATA_KEY, session_command_hook_token, session_inbox_hook_token,
};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, StartOptions, WorkflowError};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value as JsonValue, json};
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
    register_inbox_owner(&engine);
    engine
        .registry()
        .register_fn(workflow_entry_workflow_id(), |_ctx, _input| {
            Box::pin(async { Ok(JsonValue::Null) })
        });
    let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    Harness {
        engine,
        store,
        runtime,
    }
}

const INBOX_OWNER: &str = "workflow//adam-session-tests//inbox-owner";

/// A stand-in session owner: claims each logical token's physical inbox hook with the same
/// `sessionId` metadata a real session records (`metadata: null` models an owner whose identity
/// cannot be hydrated), then accepts commands until a `reset` retires it.
fn register_inbox_owner(engine: &Arc<Engine>) {
    engine.registry().register_fn(INBOX_OWNER, |ctx, input| {
        Box::pin(async move {
            let token = input["token"].as_str().unwrap_or_default().to_string();
            let metadata = match &input["sessionId"] {
                JsonValue::String(session_id) => {
                    Some(json!({ SESSION_INBOX_SESSION_ID_METADATA_KEY: session_id }))
                }
                _ => None,
            };
            let hook = ctx.create_hook(adam_workflow::ctx::HookOptions {
                token: Some(session_inbox_hook_token(&token)),
                metadata,
                is_system: true,
                ..Default::default()
            });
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

/// Starts an owner run `run_id` claiming `token` and drives it to its park.
async fn seed_owner(h: &Harness, run_id: &str, token: &str, session_id: Option<&str>) {
    h.engine
        .start(
            INBOX_OWNER,
            json!({ "token": token, "sessionId": session_id }),
            StartOptions {
                run_id: Some(run_id.to_string()),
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
        result_json(&result),
        json!({ "sessionId": "owner-run", "status": "accepted" })
    );
    assert_eq!(
        resumed(&h, "test:token"),
        vec![to_json(&SessionCommand::Send(command))]
    );
}

/// "distinguishes an unclaimed inbox for a %s workflow" (all five statuses)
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

        let expected = if status == "pending" || status == "running" {
            json!({ "status": "session_not_active", "retryable": true })
        } else {
            json!({ "status": "session_not_active" })
        };
        assert_eq!(result_json(&result), expected, "{status}");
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
#[tokio::test]
async fn does_not_report_an_accepted_command_as_missing_when_metadata_hydration_fails() {
    let h = harness();
    seed_owner(&h, "owner", "alias", None).await;

    let error = h
        .runtime
        .dispatch_continuation("alias", send("once"))
        .await
        .expect_err("identity cannot be resolved");

    assert!(error.to_string().contains("command accepted"), "{error}");
    assert_eq!(resumed(&h, "alias").len(), 1);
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
        result_json(&result),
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
        result_json(&result),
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

/// Installs one bundled root agent (`limits.sessionTimeoutMs: 86_400_000`) for the whole binary.
async fn install_bundle() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(install_bundle_snapshot);
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
}

const BUNDLED_SESSION_TIMEOUT_MS: i64 = 86_400_000;

fn model_reference(id: &str) -> adam_compiler::manifest::CompiledRuntimeModelReference {
    adam_compiler::manifest::CompiledRuntimeModelReference {
        id: id.into(),
        routing: adam_definitions::agent::ModelRouting::Gateway {
            target: id.split('/').next().unwrap_or_default().into(),
            byok: None,
        },
        context_window_tokens: Some(200_000),
        max_output_tokens: None,
        provider_options: None,
        source: None,
    }
}

fn install_bundle_snapshot() {
    use adam_compiler::manifest::{
        CompiledAgentCompactionDefinition, CompiledAgentDefinition,
        CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
    };
    let config = CompiledAgentDefinition {
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: None,
        experimental: None,
        name: "test-agent".into(),
        output_schema: None,
        reasoning: None,
        limits: Some(
            serde_json::from_value(json!({ "sessionTimeoutMs": BUNDLED_SESSION_TIMEOUT_MS }))
                .unwrap(),
        ),
        source: adam_definitions::source_ref::ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(model_reference("openai/gpt-5.5")),
        dynamic_model: None,
    };
    let binding = |logical_path: &str, runtime_entry: bool| {
        adam_compiler::source_graph::CompiledModuleBinding {
            backing: adam_compiler::source_graph::AgentSourceBacking::Programmatic {
                dependencies: None,
                module_id: logical_path.into(),
                parameters: None,
                registry_id: "tests".into(),
                revision: "1".into(),
                semantic_revision: None,
            },
            logical_path: logical_path.into(),
            owner: adam_compiler::source_graph::AgentSourceOwner::Application,
            usage: adam_compiler::source_graph::CompiledModuleUsage {
                compile: true,
                runtime_entry,
            },
        }
    };
    let mut bindings = indexmap::IndexMap::new();
    bindings.insert("agent".to_string(), binding("agent.rs", false));
    bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            sandbox: Some(adam_compiler::manifest::CompiledSandboxDefinition {
                backend_name: None,
                description: None,
                inherits_parent: None,
                export_name: None,
                logical_path: "sandbox.rs".into(),
                revalidation_key: None,
                source_hash: "test".into(),
                source_id: "sandbox".into(),
                source_kind: Default::default(),
            }),
            ..Default::default()
        },
        config,
        Vec::new(),
    )
    .expect("manifest");
    let mut modules = indexmap::IndexMap::new();
    modules.insert(
        "sandbox".to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(
            adam_definitions::Export::Sandbox(Arc::new(
                adam_definitions::sandbox::SandboxDefinition::Own(
                    adam_definitions::sandbox::OwnSandboxDefinition {
                        backend: None,
                        description: None,
                        on_session: None,
                        bootstrap: None,
                        revalidation_key: None,
                    },
                ),
            )),
        ),
    );
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        adam_compiler::module_map::CompiledModuleNodeScope { modules },
    );
    adam_runtime::runtime_session::install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(adam_compiler::module_map::CompiledModuleMap { nodes }),
    });
}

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
