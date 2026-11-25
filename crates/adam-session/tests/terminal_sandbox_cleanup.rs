//! Real workflow journals and retained runtime definitions; no sandbox compute or model calls.

#[path = "support/mod.rs"]
mod support;

use std::sync::{Arc, Mutex};

use adam_context::keys::SESSION_ID_KEY;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxBackendSessionState, SandboxBackendSource,
    SandboxTerminalCleanupInput, SandboxTerminalReason,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, JsonValue, RunMode, TokenUsage};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::sandbox_registry::RuntimeSandboxInheritance;
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::{SessionError, SessionResult};
use adam_session::session::finalization::{
    SessionFinalizationContext, SessionTerminalOutcome, finalize_session,
};
use adam_session::session::turn_step_types::TurnOutcome;
use adam_workflow::{Engine, EventData, WorkflowCtx, WorkflowError};
use futures::TryFutureExt;
use serde_json::json;

// The compiled root bundle is shared inside this test binary. Serialize registry overrides;
// the product's retained-bundle codec still performs every actual cleanup-step lookup.
static BUNDLE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Calls {
    events: Mutex<Vec<String>>,
    targets: Mutex<Vec<SandboxTerminalCleanupInput>>,
    fail_cleanup: bool,
    fail_callback: bool,
    fail_children: bool,
    lookup: Option<&'static str>,
    unavailable_template: bool,
}

impl Calls {
    fn record(&self, event: &str) {
        self.events.lock().unwrap().push(event.into());
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }
}

struct Backend(Arc<Calls>);

impl SandboxBackend for Backend {
    fn name(&self) -> &str {
        "terminal-fixture"
    }

    fn create(
        &self,
        _: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.0.record("FORBIDDEN-create");
        Box::pin(async { Err("Terminal cleanup must not create or reattach compute.".into()) })
    }

    fn prewarm(
        &self,
        _: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        self.0.record("FORBIDDEN-prewarm");
        Box::pin(async { Err("Terminal cleanup must not prewarm.".into()) })
    }

    fn supports_terminal_lookup(&self) -> bool {
        self.0.lookup.is_some()
    }

    fn lookup_terminal_state<'a>(
        &'a self,
        _: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SandboxBackendSessionState>, BoxError>> {
        self.0.record("lookup");
        Box::pin(async move {
            Ok(match self.0.lookup {
                Some("absent") => None,
                Some(mode) => Some(SandboxBackendSessionState {
                    backend_name: if mode == "foreign-backend" {
                        "foreign"
                    } else {
                        self.name()
                    }
                    .into(),
                    session_key: if mode == "foreign-key" {
                        "foreign"
                    } else {
                        key
                    }
                    .into(),
                    metadata: Default::default(),
                }),
                None => panic!("unsupported lookup called"),
            })
        })
    }

    fn cleanup_terminal(
        &self,
        target: SandboxTerminalCleanupInput,
    ) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        self.0.record("cleanup");
        self.0.targets.lock().unwrap().push(target);
        Box::pin(async move {
            if self.0.fail_cleanup {
                Err("injected unresolved cleanup".into())
            } else {
                Ok(json!({"nativeProof":"exact-resource-generation"}))
            }
        })
    }

    fn acknowledge_terminal_cleanup(
        &self,
        target: SandboxTerminalCleanupInput,
        receipt: JsonValue,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.record("ack");
        assert_eq!(receipt, json!({"nativeProof":"exact-resource-generation"}));
        assert_eq!(
            serde_json::to_value(&target).unwrap(),
            serde_json::to_value(
                self.0
                    .targets
                    .lock()
                    .unwrap()
                    .last()
                    .expect("ACK follows exact cleanup")
            )
            .unwrap()
        );
        Box::pin(async { Ok(()) })
    }
}

impl ChildSessionRuntime for Calls {
    fn terminate_child_sessions<'a>(
        &'a self,
        _: &'a JsonObject,
        _: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.record("children");
        Box::pin(async move {
            if self.fail_children {
                Err(SessionError::message("injected child teardown failure"))
            } else {
                Ok(())
            }
        })
    }

    fn fire_session_callback<'a>(
        &'a self,
        _: &'a JsonObject,
        _: JsonValue,
        _: bool,
        _: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.record("callback");
        Box::pin(async move {
            if self.fail_callback {
                Err(SessionError::message("original callback failure"))
            } else {
                Ok(())
            }
        })
    }

    fn notify_delegated_parent<'a>(
        &'a self,
        _: &'a JsonObject,
        _: JsonValue,
        _: bool,
        _: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.record("parent");
        Box::pin(async { Ok(()) })
    }
}

fn checkpoint(id: &str, sandbox: bool) -> DurableSessionState {
    create_durable_session_state(&HarnessSession {
        session_id: id.into(),
        sandbox_state: sandbox.then(|| SandboxBackendSessionState {
            backend_name: "terminal-fixture".into(),
            session_key: "opaque-original-key".into(),
            metadata: json!({"resource":"persisted-resource"})
                .as_object()
                .unwrap()
                .clone(),
        }),
        ..Default::default()
    })
}

async fn context(id: &str, calls: &Arc<Calls>, borrowed: bool) -> JsonObject {
    support::bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    let mut registry = bundle.node.sandbox_registry();
    registry.sandbox.definition.backend = Some(SandboxBackendSource::Value(Arc::new(Backend(
        calls.clone(),
    ))));
    if calls.unavailable_template {
        registry.sandbox.definition.bootstrap = Some(Arc::new(|_| {
            Box::pin(async { panic!("terminal lookup must never bootstrap") })
        }));
        registry.sandbox.definition.source_hash = None;
        assert!(
            adam_runtime::sandbox_keys::create_runtime_sandbox_template_plan(
                &registry.sandbox.definition,
                &registry.sandbox.workspace_resource_root
            )
            .is_err()
        );
    } else {
        registry.sandbox.definition.bootstrap = None;
    }
    registry.sandbox.inheritance = borrowed.then(|| RuntimeSandboxInheritance {
        definition: registry.sandbox.definition.clone(),
        node_id: "parent-owner".into(),
        workspace_resource_root: registry.sandbox.workspace_resource_root.clone(),
    });
    *bundle.node.sandbox_registry.write() = registry;
    let mut context = adam_context::ContextContainer::new();
    context.set(&BUNDLE_KEY, bundle);
    context.set(&SESSION_ID_KEY, id.into());
    adam_context::serialize_context(&context).unwrap()
}

fn done() -> SessionTerminalOutcome {
    SessionTerminalOutcome::Done(TurnOutcome::Done {
        output: json!("original-output"),
        is_error: None,
        usage: None,
        usage_delta: None,
    })
}

async fn terminal(
    ctx: WorkflowCtx,
    serialized: JsonObject,
    state: DurableSessionState,
    outcome: SessionTerminalOutcome,
    calls: Arc<Calls>,
    children_terminated: bool,
) -> Result<JsonValue, Box<WorkflowError>> {
    let children = StepChildSessionRuntime::new(ctx.clone(), calls);
    let writable = ctx.writable(None);
    let result = finalize_session(
        &outcome,
        SessionFinalizationContext {
            ctx: &ctx,
            caller: None,
            serialized_context: &serialized,
            session_state: Some(&state),
            mode: RunMode::Task,
            session_writable: &writable,
            children: children.as_ref(),
            children_terminated,
        },
    )
    .await;
    Ok(match result {
        Ok(result) => json!({"result":result}),
        Err(error) => json!({"error":error.to_string()}),
    })
}

async fn run_case(
    id: &str,
    calls: Arc<Calls>,
    outcome: SessionTerminalOutcome,
    sandbox: bool,
    borrowed: bool,
) -> (Arc<Engine>, JsonValue) {
    let serialized = context(id, &calls, borrowed).await;
    let state = checkpoint(id, sandbox);
    let world = support::World::new();
    let handle = support::start_ctx(&world.engine, id, move |ctx| {
        terminal(
            ctx,
            serialized.clone(),
            state.clone(),
            outcome.clone(),
            calls.clone(),
            false,
        )
        .map_err(|error| *error)
    })
    .await;
    world.drive(id, 200).await;
    (world.engine, handle.return_value().await.unwrap())
}

async fn created_steps(engine: &Engine, id: &str) -> Vec<(String, String, JsonValue)> {
    engine
        .store()
        .list_events(id, 0, 1000)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| {
            if let EventData::StepCreated { step_name, input } = event.data {
                Some((event.correlation_id.unwrap(), step_name, input))
            } else {
                None
            }
        })
        .collect()
}

#[tokio::test]
async fn terminal_done_expired_and_failed_use_the_persisted_target_after_existing_notifications() {
    let _guard = BUNDLE_LOCK.lock().await;
    for (id, outcome, reason) in [
        ("terminal-done", done(), SandboxTerminalReason::Completed),
        (
            "terminal-expired",
            SessionTerminalOutcome::Expired,
            SandboxTerminalReason::Expired,
        ),
        (
            "terminal-failed",
            SessionTerminalOutcome::Failed {
                error: json!({"message":"original-failure"}),
                turn_id: None,
            },
            SandboxTerminalReason::Failed,
        ),
    ] {
        let calls = Arc::new(Calls::default());
        let (engine, result) = run_case(id, calls.clone(), outcome, true, false).await;
        assert!(result.get("error").is_none(), "{result:?}");
        {
            let targets = calls.targets.lock().unwrap();
            assert_eq!(targets.len(), 1);
            assert_eq!(targets[0].session_id, id);
            assert_eq!(
                targets[0].state,
                checkpoint(id, true)
                    .session()
                    .sandbox_state
                    .clone()
                    .unwrap()
            );
            assert_eq!(targets[0].reason, reason);
        }
        let log = calls.events();
        assert_eq!(log, ["children", "callback", "parent", "cleanup", "ack"]);
        let steps = created_steps(&engine, id).await;
        let names: Vec<_> = steps.iter().map(|(_, name, _)| name.as_str()).collect();
        let parent = names
            .iter()
            .position(|name| *name == "notifyDelegatedParent")
            .unwrap();
        assert_eq!(
            &names[parent + 1..],
            [
                "endSessionSandbox",
                "checkpointTerminalSessionSandbox",
                "acknowledgeSessionSandboxCleanup"
            ]
        );
        let saved = engine
            .store()
            .list_steps(id)
            .await
            .unwrap()
            .into_iter()
            .find(|step| step.step_name == "checkpointTerminalSessionSandbox")
            .unwrap();
        assert!(
            saved.output.as_ref().unwrap()["sessionState"]["snapshot"]["session"]
                .get("sandboxState")
                .is_none(),
            "the cleared checkpoint must be journaled before provider record retirement"
        );
        if reason == SandboxTerminalReason::Completed {
            assert_eq!(result["result"]["output"], "original-output");
        }
        if reason == SandboxTerminalReason::Failed {
            assert_eq!(result["result"]["isError"], true);
        }
    }
}

#[tokio::test]
async fn terminal_cleanup_is_attempted_despite_child_and_prior_callback_failure() {
    let _guard = BUNDLE_LOCK.lock().await;
    let calls = Arc::new(Calls {
        fail_children: true,
        fail_callback: true,
        ..Default::default()
    });
    let (_, result) = run_case("terminal-prior-failure", calls.clone(), done(), true, false).await;
    assert!(
        result["error"]
            .as_str()
            .unwrap()
            .contains("original callback failure")
    );
    assert_eq!(calls.events(), ["children", "callback", "cleanup", "ack"]);
    assert_eq!(calls.targets.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn terminal_cleanup_exhaustion_preserves_original_result_and_never_acknowledges_unknown_effects()
 {
    let _guard = BUNDLE_LOCK.lock().await;
    let calls = Arc::new(Calls {
        fail_cleanup: true,
        ..Default::default()
    });
    let (engine, result) =
        run_case("terminal-exhaustion", calls.clone(), done(), true, false).await;
    assert_eq!(result["result"]["output"], "original-output");
    let log = calls.events();
    assert!(
        !log.iter()
            .any(|event| event == "ack" || event.starts_with("FORBIDDEN"))
    );
    assert_eq!(
        calls.targets.lock().unwrap().len(),
        1 + adam_workflow::ctx::DEFAULT_STEP_MAX_RETRIES as usize
    );
    let steps = created_steps(&engine, "terminal-exhaustion").await;
    assert!(
        !steps
            .iter()
            .any(|(_, name, _)| name == "checkpointTerminalSessionSandbox"
                || name == "acknowledgeSessionSandboxCleanup")
    );
}

#[tokio::test]
async fn terminal_no_state_and_borrowed_parent_sandbox_have_no_provider_effect() {
    let _guard = BUNDLE_LOCK.lock().await;
    for (id, state, borrowed) in [
        ("terminal-unused", false, false),
        ("terminal-borrowed", true, true),
    ] {
        let calls = Arc::new(Calls::default());
        let (engine, result) = run_case(id, calls.clone(), done(), state, borrowed).await;
        assert_eq!(result["result"]["output"], "original-output");
        assert!(calls.targets.lock().unwrap().is_empty());
        assert_eq!(calls.events(), ["children", "callback", "parent"]);
        let steps = created_steps(&engine, id).await;
        assert!(
            !steps
                .iter()
                .any(|(_, name, _)| name == "acknowledgeSessionSandboxCleanup")
        );
        if !state {
            assert!(!steps.iter().any(|(_, name, _)| name == "endSessionSandbox"));
        }
    }
}

#[tokio::test]
async fn terminal_upgrade_preserves_prior_notification_ids_and_inputs_on_unfinished_history() {
    let _guard = BUNDLE_LOCK.lock().await;
    let id = "terminal-upgrade-inflight";
    let calls = Arc::new(Calls::default());
    let serialized = context(id, &calls, false).await;
    let state = checkpoint(id, true);
    let mut world = support::World::new();
    support::start_ctx(&world.engine, id, |_| async { Ok(JsonValue::Null) }).await;
    // Model interruption after the old notification was admitted but before its first attempt.
    // Do not execute a failing old body: its retries use Tokio time, even with a frozen clock.
    let first = format!("step_{id}_000001");
    let second = format!("step_{id}_000002");
    let input = json!({"output":"original-output","isError":false});
    for (correlation, data) in [
        (None, EventData::RunStarted {}),
        (
            Some(first.clone()),
            EventData::StepCreated {
                step_name: "fireSessionCallback".into(),
                input: input.clone(),
            },
        ),
        (
            Some(first.clone()),
            EventData::StepStarted {
                step_name: Some("fireSessionCallback".into()),
                attempt: Some(1),
                owner_message_id: None,
            },
        ),
        (
            Some(first),
            EventData::StepCompleted {
                step_name: Some("fireSessionCallback".into()),
                result: json!({"ok":null}),
            },
        ),
        (
            Some(second),
            EventData::StepCreated {
                step_name: "notifyDelegatedParent".into(),
                input,
            },
        ),
    ] {
        world
            .engine
            .store()
            .create_event(
                Some(id),
                adam_workflow::CreateEvent::new(correlation.as_deref(), data),
                Default::default(),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        world.engine.get_run(id).status().await.unwrap(),
        adam_workflow::RunStatus::Running
    );
    let steps = world.engine.store().list_steps(id).await.unwrap();
    let callback = steps
        .iter()
        .find(|step| step.step_name == "fireSessionCallback")
        .unwrap();
    let parent = steps
        .iter()
        .find(|step| step.step_name == "notifyDelegatedParent")
        .unwrap();
    assert_eq!(callback.status, adam_workflow::StepStatus::Completed);
    assert_eq!(parent.status, adam_workflow::StepStatus::Pending);
    assert_eq!(parent.attempt, 0);
    assert!(
        !world
            .engine
            .store()
            .list_events(id, 0, 1000)
            .await
            .unwrap()
            .iter()
            .any(|event| {
                matches!(
                    event.data,
                    EventData::RunFailed { .. } | EventData::StepFailed { .. }
                )
            })
    );
    let before = created_steps(&world.engine, id).await;
    assert_eq!(before.len(), 2);
    world.engine = Engine::with_clock(
        world.store.clone(),
        adam_workflow::WorkflowRegistry::new(),
        adam_workflow::EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..adam_workflow::EngineConfig::for_deployment("adam-session-tests")
        },
        world.clock.clone(),
    );
    let observed = calls.clone();
    world.engine.registry().register_fn(
        format!("workflow//adam-session-tests//{id}"),
        move |ctx, _| {
            Box::pin(
                terminal(
                    ctx,
                    serialized.clone(),
                    state.clone(),
                    done(),
                    calls.clone(),
                    true,
                )
                .map_err(|error| *error),
            )
        },
    );
    world.drive(id, 200).await;
    assert_eq!(
        world.engine.get_run(id).return_value().await.unwrap()["result"]["output"],
        "original-output"
    );
    let after = created_steps(&world.engine, id).await;
    assert_eq!(
        &after[..before.len()],
        before.as_slice(),
        "existing positional IDs, step names and exact inputs survive upgrade"
    );
    assert_eq!(after[2].1, "endSessionSandbox");
    assert_eq!(observed.events(), ["parent", "cleanup", "ack"]);
}

#[tokio::test]
async fn terminal_upgrade_does_not_backfill_completed_workflow_histories() {
    let _guard = BUNDLE_LOCK.lock().await;
    let id = "terminal-upgrade-completed";
    let calls = Arc::new(Calls::default());
    let serialized = context(id, &calls, false).await;
    let state = checkpoint(id, true);
    let engine = support::build_engine();
    support::run_ctx_on(&engine, id, |ctx| async move {
        ctx.step(
            "fireSessionCallback",
            json!({"output":"original-output","isError":false}),
            |_, _| async { Ok(json!({"ok":null})) },
        )
        .await?;
        Ok(json!("already-completed"))
    })
    .await
    .1
    .unwrap();
    let before = engine.store().list_events(id, 0, 1000).await.unwrap();
    let observed = calls.clone();
    engine.registry().register_fn(
        format!("workflow//adam-session-tests//{id}"),
        move |ctx, _| {
            Box::pin(
                terminal(
                    ctx,
                    serialized.clone(),
                    state.clone(),
                    done(),
                    observed.clone(),
                    true,
                )
                .map_err(|error| *error),
            )
        },
    );
    engine.execute_once(id).await.unwrap();
    assert_eq!(
        engine.store().list_events(id, 0, 1000).await.unwrap(),
        before
    );
    assert!(
        calls.events().is_empty(),
        "completed history must never invoke new cleanup or notifications"
    );
    assert_eq!(
        engine.get_run(id).return_value().await.unwrap(),
        "already-completed"
    );
}

#[tokio::test]
async fn terminal_lookup_absence_foreign_results_and_borrowed_providers_never_delete() {
    let _guard = BUNDLE_LOCK.lock().await;
    for (id, mode, borrowed) in [
        ("lookup-absent", "absent", false),
        ("lookup-foreign-backend", "foreign-backend", false),
        ("lookup-foreign-key", "foreign-key", false),
        ("lookup-borrowed", "foreign-key", true),
    ] {
        let calls = Arc::new(Calls {
            lookup: Some(mode),
            ..Default::default()
        });
        let (engine, result) = run_case(id, calls.clone(), done(), false, borrowed).await;
        assert_eq!(result["result"]["output"], "original-output");
        assert!(calls.targets.lock().unwrap().is_empty());
        assert!(
            !calls.events().iter().any(|event| event == "cleanup"
                || event == "ack"
                || event.starts_with("FORBIDDEN"))
        );
        assert_eq!(
            calls
                .events()
                .iter()
                .filter(|event| *event == "lookup")
                .count(),
            if borrowed {
                0
            } else if mode == "absent" {
                1
            } else {
                1 + adam_workflow::ctx::DEFAULT_STEP_MAX_RETRIES as usize
            }
        );
        assert!(
            !created_steps(&engine, id)
                .await
                .iter()
                .any(|(_, name, _)| name == "endSessionSandbox"
                    || name == "acknowledgeSessionSandboxCleanup")
        );
    }
}

#[tokio::test]
async fn terminal_lookup_uses_the_owner_key_without_preparing_the_current_template() {
    let _guard = BUNDLE_LOCK.lock().await;
    let calls = Arc::new(Calls {
        lookup: Some("present"),
        unavailable_template: true,
        ..Default::default()
    });
    let (engine, result) = run_case(
        "lookup-without-template",
        calls.clone(),
        done(),
        false,
        false,
    )
    .await;
    assert_eq!(result["result"]["output"], "original-output");
    assert_eq!(
        calls
            .events()
            .iter()
            .filter(|event| event.as_str() == "lookup")
            .count(),
        1,
        "current template errors must not prevent exact provider discovery"
    );
    assert_eq!(
        calls
            .events()
            .iter()
            .filter(|event| event.as_str() == "cleanup")
            .count(),
        1
    );
    assert_eq!(
        calls
            .events()
            .iter()
            .filter(|event| event.as_str() == "ack")
            .count(),
        1
    );
    assert!(
        !calls
            .events()
            .iter()
            .any(|event| event.starts_with("FORBIDDEN"))
    );
    {
        let targets = calls.targets.lock().unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].session_id, "lookup-without-template");
        assert_eq!(targets[0].state.backend_name, "terminal-fixture");
        assert!(!targets[0].state.session_key.is_empty());
    }
    let steps = created_steps(&engine, "lookup-without-template").await;
    for name in [
        "resolveTerminalSessionSandbox",
        "endSessionSandbox",
        "checkpointTerminalSessionSandbox",
        "acknowledgeSessionSandboxCleanup",
    ] {
        assert_eq!(
            steps.iter().filter(|(_, step, _)| step == name).count(),
            1,
            "{name}"
        );
    }
    let saved = engine
        .store()
        .list_steps("lookup-without-template")
        .await
        .unwrap();
    assert!(
        saved
            .iter()
            .any(|step| step.step_name == "checkpointTerminalSessionSandbox"
                && step.status == adam_workflow::StepStatus::Completed)
    );
}

#[tokio::test]
async fn terminal_cleanup_requires_the_actual_workflow_and_consistent_session_context() {
    let _guard = BUNDLE_LOCK.lock().await;
    for mode in [
        "foreign-run",
        "foreign-snapshot",
        "missing-context",
        "foreign-context",
    ] {
        let id = format!("terminal-owner-{mode}");
        let calls = Arc::new(Calls::default());
        let mut serialized = context(&id, &calls, false).await;
        let mut state = checkpoint(&id, true);
        match mode {
            "foreign-run" => {
                state = checkpoint("another-session", true);
                serialized = context("another-session", &calls, false).await;
            }
            "foreign-snapshot" => state.snapshot.session.session_id = "another-session".into(),
            "missing-context" => {
                serialized.remove(SESSION_ID_KEY.name());
            }
            "foreign-context" => {
                serialized = context("another-session", &calls, false).await;
            }
            _ => unreachable!(),
        }
        let world = support::World::new();
        let observed = calls.clone();
        let handle = support::start_ctx(&world.engine, &id, move |ctx| {
            terminal(
                ctx,
                serialized.clone(),
                state.clone(),
                done(),
                observed.clone(),
                false,
            )
            .map_err(|error| *error)
        })
        .await;
        world.drive(&id, 200).await;
        let result = handle.return_value().await.unwrap();
        assert_eq!(
            result["result"]["output"], "original-output",
            "{mode}: {result}"
        );
        assert!(
            calls.targets.lock().unwrap().is_empty(),
            "{mode}: foreign checkpoint authorized cleanup"
        );
        assert!(
            !calls.events().iter().any(|e| e == "lookup"
                || e == "cleanup"
                || e == "ack"
                || e.starts_with("FORBIDDEN")),
            "{mode}: {:?}",
            calls.events()
        );
        let steps = created_steps(&world.engine, &id).await;
        assert!(
            !steps.iter().any(|(_, name, _)| matches!(
                name.as_str(),
                "resolveTerminalSessionSandbox"
                    | "checkpointTerminalSessionSandbox"
                    | "acknowledgeSessionSandboxCleanup"
            )),
            "{mode}: invalid owner was checkpointed"
        );
    }
}
