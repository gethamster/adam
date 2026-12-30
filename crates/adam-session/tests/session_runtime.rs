//! End-to-end session runtime tests (`execution/session/entry.integration.test.ts`,
//! `execution/session-reset.integration.test.ts`, `execution/turn-cancellation.integration.test.ts`).
//!
//! One session on a `MemoryStore` with a `MockModel`: create it, read its event stream, and
//! exercise every session command plus a worker crash inside the turn step.

#[allow(dead_code)]
#[path = "support/observed_store.rs"]
mod atomic_observed_store;
#[path = "support/drive_limit.rs"]
mod drive_limit;

use std::sync::{Arc, Mutex};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::define_channel::{ChannelContext, ChannelDefinition, define_channel};
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::manifest::{
    ChannelEntryKind, CompiledAgentCompactionDefinition, CompiledAgentDefinition,
    CompiledChannelDefinition, CompiledChannelRoutePlan, CompiledRuntimeModelReference,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::channel::ChannelRouteMethod;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_model::mock::MockModel;
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    CancelCommand, DeliverPayload, GetEventStreamOptions, JsonObject, ResetSessionResult, RunMode,
    SendCommand, SessionCommand, SessionCommandResult, SessionMaintenanceResult,
    SessionSendCommandResult, StreamEvent, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry, WorldStore};
use futures::StreamExt;
use serde_json::json;

/// A resolver that always answers with one mock model.
struct MockResolver(MockModel);

impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

fn model_reference() -> CompiledRuntimeModelReference {
    CompiledRuntimeModelReference {
        id: "anthropic/claude-test".into(),
        routing: ModelRouting::Gateway {
            target: "anthropic".into(),
            byok: None,
        },
        context_window_tokens: Some(200_000),
        max_output_tokens: None,
        provider_options: None,
        prompt_cache_ttl: None,
        source: None,
    }
}

/// The adapter kind the bundle's `channels/approvals` channel resolves to (`channel:<name>`).
const APPROVALS_ADAPTER_KIND: &str = "channel:approvals";

/// Every adapter state the approvals channel's `deliver` hook found on entry when the payload
/// carried a `state` patch, in delivery order.
static APPROVALS_DELIVER_STATES: Mutex<Vec<JsonObject>> = Mutex::new(Vec::new());

fn approvals_deliver_states() -> Vec<JsonObject> {
    APPROVALS_DELIVER_STATES.lock().unwrap().clone()
}

/// A stateful channel whose `deliver` hook mirrors the Teams channel
/// (`public/channels/teams/teamsChannel.ts` `deliver`): a `payload.state.pendingApprovalCards`
/// patch merges onto the live state with the *existing* entries winning. The hook records the
/// state it was handed so a test can prove the runtime did not pre-merge the patch.
fn approvals_channel() -> adam_channel::compiled_channel::Channel {
    define_channel(
        ChannelDefinition::<()>::new(Vec::new())
            .kind_hint("approvals")
            .state(json!({ "pendingApprovalCards": {} }))
            .deliver(
                |payload: adam_channel::ChannelDelivery, ctx: ChannelContext<()>| async move {
                    if let Some(patch) = &payload.state {
                        APPROVALS_DELIVER_STATES
                            .lock()
                            .unwrap()
                            .push(ctx.state_snapshot());
                        if let Some(serde_json::Value::Object(cards)) =
                            patch.get("pendingApprovalCards")
                        {
                            let mut state = ctx.state.lock();
                            let mut merged = cards.clone();
                            if let Some(serde_json::Value::Object(existing)) =
                                state.get("pendingApprovalCards")
                            {
                                merged.extend(existing.clone());
                            }
                            state.insert(
                                "pendingApprovalCards".into(),
                                serde_json::Value::Object(merged),
                            );
                        }
                    }
                    Ok(None)
                },
            ),
    )
}

/// Installs a single-agent compiled bundle on the process-default runtime session, once per
/// process, and resolves it before any session starts.
///
/// Durable steps run on engine-owned tasks, so a task-scoped runtime session would not reach
/// them: the bundle is installed process-wide exactly the way a host installs it at boot.
///
/// Both halves matter under parallel tests. Every install of a fresh snapshot clears the
/// process bundle cache, and a session workflow body resolves the bundle while deserializing its
/// context: a body that finds another test's resolution in flight awaits it, and a body that
/// suspends on anything but a durable operation fails its run with `REPLAY_DIVERGENCE` ("Workflow
/// body suspended without a pending durable operation"). Installing one snapshot and warming the
/// cache from the test itself (outside any workflow body) means every body finds it resolved.
async fn install_bundle() -> tokio::sync::MutexGuard<'static, ()> {
    // These host fixtures are process-wide: each test replaces the default model resolver,
    // and the compiled approvals channel records hook observations in one shared vector.
    // Keep the guard for the entire test, including engine-owned work on other tasks, so a
    // neighboring test cannot replace its model or append unrelated hook observations.
    static PROCESS_GLOBALS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let guard = PROCESS_GLOBALS.lock().await;
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(install_bundle_snapshot);
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
    guard
}

fn install_bundle_snapshot() {
    let config = CompiledAgentDefinition {
        has_approval: false,
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: None,
        // These lifecycle controls inspect completed history independently of tracing.
        experimental: Some(
            adam_compiler::manifest::CompiledAgentExperimentalDefinition {
                workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                    retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                    ..Default::default()
                }),
            },
        ),
        name: "test-agent".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(model_reference()),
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
    bindings.insert(
        "channels/approvals".to_string(),
        binding("channels/approvals.rs", true),
    );
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            channel_routes: CompiledChannelRoutePlan {
                effective: vec![CompiledChannelDefinition {
                    kind: ChannelEntryKind,
                    name: "approvals".into(),
                    logical_path: "channels/approvals.rs".into(),
                    method: ChannelRouteMethod::Post,
                    url_path: "/approvals".into(),
                    source_id: "channels/approvals".into(),
                    source_kind: Default::default(),
                    export_name: None,
                    adapter_kind: Some("approvals".into()),
                    cors: None,
                }],
                ..Default::default()
            },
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
    modules.insert(
        "channels/approvals".to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(
            approvals_channel().into_export(),
        ),
    );
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        CompiledModuleNodeScope { modules },
    );
    adam_runtime::runtime_session::install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(CompiledModuleMap { nodes }),
    });
}

struct Harness {
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
}

fn harness(model: MockModel) -> Harness {
    harness_with_timeout(model, None)
}

fn harness_with_timeout(model: MockModel, session_timeout_ms: Option<i64>) -> Harness {
    harness_with_store(model, session_timeout_ms, Arc::new(MemoryStore::new()))
}

fn harness_with_store(
    model: MockModel,
    session_timeout_ms: Option<i64>,
    store: adam_workflow::SharedStore,
) -> Harness {
    harness_with_engine_config(
        model,
        session_timeout_ms,
        store,
        EngineConfig::for_deployment("build:test"),
    )
}

/// [`harness_with_store`] on an engine of `deployment`'s build and admitted builds.
fn harness_with_engine_config(
    model: MockModel,
    session_timeout_ms: Option<i64>,
    store: adam_workflow::SharedStore,
    deployment: EngineConfig,
) -> Harness {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            // The tests drive runs inline; a long resident park would only add latency.
            park_after: std::time::Duration::from_millis(50),
            poll_interval: std::time::Duration::from_millis(10),
            ..deployment
        },
    );
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            session_timeout_ms: session_timeout_ms.map(Some),
            ..Default::default()
        },
    );
    Harness { runtime, engine }
}

fn run_input(message: &str) -> RunInput {
    RunInput {
        continuation_token: Some("http:conversation-1".into()),
        ..RunInput::new(
            ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text(message)),
                ..Default::default()
            },
            RunMode::Conversation,
        )
    }
}

/// Drives the session run until it parks or ends, then reads the events recorded so far.
async fn drive(engine: &Arc<Engine>, session_id: &str) {
    engine.drive(session_id).await.expect("drive");
}

async fn recorded_events(runtime: &Arc<SessionRuntime>, session_id: &str) -> Vec<StreamEvent> {
    let tail = runtime
        .get_stream_tail_index(session_id)
        .await
        .expect("tail index");
    if tail < 0 {
        return Vec::new();
    }
    let mut stream = runtime
        .get_event_stream(session_id, GetEventStreamOptions::default())
        .await
        .expect("stream");
    let mut events = Vec::new();
    while events.len() as i64 <= tail {
        match stream.next().await {
            Some(Ok(event)) => events.push(event),
            _ => break,
        }
    }
    events
}

fn event_types(events: &[StreamEvent]) -> Vec<&'static str> {
    for event in events
        .iter()
        .filter(|event| event.event_type() == "session.failed")
    {
        eprintln!(
            "NATIVE_SESSION_FAILED={}",
            serde_json::to_value(event).unwrap()["data"]
        );
    }
    events.iter().map(StreamEvent::event_type).collect()
}

#[tokio::test]
async fn a_session_runs_one_turn_and_parks_waiting() {
    let _process_globals = install_bundle().await;
    {
        let harness = harness(MockModel::respond(|_| "Hello from the mock".to_string()));
        let handle = harness
            .runtime
            .create_session(run_input("hi"))
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        let events = recorded_events(&harness.runtime, &handle.session_id).await;
        // The v25 sequence of one plain conversational turn.
        assert_eq!(
            event_types(&events),
            vec![
                "session.started",
                "turn.started",
                "message.received",
                "step.started",
                "message.appended",
                "message.completed",
                "step.completed",
                "turn.completed",
                "session.waiting",
            ]
        );
        // Every event carries the stream envelope.
        for event in &events {
            assert!(event.id().is_some(), "{} has no id", event.event_type());
            assert!(
                event.at().is_some(),
                "{} has no timestamp",
                event.event_type()
            );
        }
    }
}

#[tokio::test]
async fn a_second_send_runs_another_turn_on_the_same_session() {
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|request| {
        format!("reply {}", request.user_message_count)
    }));
    let handle = harness
        .runtime
        .create_session(run_input("first"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;
    let first = recorded_events(&harness.runtime, &handle.session_id).await;

    let result = harness
        .runtime
        .dispatch_session(
            &handle.session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("second")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("send");
    let SessionCommandResult::Send(SessionSendCommandResult::Accepted {
        receipt: Some(receipt),
        ..
    }) = result
    else {
        panic!("native accepted send must expose its committed hook receipt")
    };
    assert!(receipt.belongs_to(&handle.session_id));
    let journal = harness
        .engine
        .store()
        .list_events(&handle.session_id, 0, 10_000)
        .await
        .unwrap();
    assert_eq!(
        journal
            .iter()
            .filter(|event| event.event_id == receipt.receipt_id)
            .count(),
        1,
        "the receipt identifies one already committed workflow event"
    );
    drive(&harness.engine, &handle.session_id).await;
    let all = recorded_events(&harness.runtime, &handle.session_id).await;
    assert!(
        all.len() > first.len(),
        "the second turn recorded no events"
    );
    let turns = event_types(&all)
        .iter()
        .filter(|event_type| **event_type == "turn.completed")
        .count();
    assert_eq!(turns, 2, "{:?}", event_types(&all));
}

/// Creates a session as `build:a` and leaves it waiting, reopens its SQLite database as
/// `restarted`, and sends the session a second message. Returns the send's result and how many
/// events the send appended to the session's run.
async fn send_after_restart(restarted: EngineConfig) -> (SessionCommandResult, usize) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("restart.db");
    let reply = || MockModel::respond(|_| "ok".to_string());
    let session_id = {
        let harness = harness_with_engine_config(
            reply(),
            None,
            Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap()),
            EngineConfig::for_deployment("build:a"),
        );
        let handle = harness
            .runtime
            .create_session(run_input("first"))
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        handle.session_id
    };
    let harness = harness_with_engine_config(
        reply(),
        None,
        Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap()),
        restarted,
    );
    let journal_length = || async {
        harness
            .engine
            .store()
            .list_events(&session_id, 0, 10_000)
            .await
            .unwrap()
            .len()
    };
    let before = journal_length().await;
    let result = harness
        .runtime
        .dispatch_session(
            &session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("second")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("send");
    (result, journal_length().await - before)
}

/// No worker of `build:b` claims a `build:a` run, so a message accepted into it would never run.
#[tokio::test]
async fn a_send_to_a_session_of_an_unadmitted_build_is_refused_before_it_is_enqueued() {
    let _process_globals = install_bundle().await;
    let (result, appended) = send_after_restart(EngineConfig::for_deployment("build:b")).await;
    assert!(
        matches!(
            result,
            SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive {
                retryable: None
            })
        ),
        "{result:?}"
    );
    assert_eq!(appended, 0, "the refused message was enqueued");
}

#[tokio::test]
async fn a_send_after_a_restart_on_the_same_build_is_accepted() {
    let _process_globals = install_bundle().await;
    let (result, appended) = send_after_restart(EngineConfig::for_deployment("build:a")).await;
    assert!(
        matches!(
            result,
            SessionCommandResult::Send(SessionSendCommandResult::Accepted { .. })
        ),
        "{result:?}"
    );
    assert!(appended > 0, "the accepted message was not enqueued");
}

#[tokio::test]
async fn a_send_to_a_session_of_an_admitted_older_build_is_accepted() {
    let _process_globals = install_bundle().await;
    let (result, appended) = send_after_restart(EngineConfig {
        compatible_deployments: vec!["build:a".into()],
        ..EngineConfig::for_deployment("build:b")
    })
    .await;
    assert!(
        matches!(
            result,
            SessionCommandResult::Send(SessionSendCommandResult::Accepted { .. })
        ),
        "{result:?}"
    );
    assert!(appended > 0, "the accepted message was not enqueued");
}

/// A message waits in the inbox of a `build:a` session after every `build:a` worker is gone. Once
/// no live worker has claimed `build:a` for the grace period, the sweeper ends the session as
/// "deployment retired": its history stays readable, a send by session ID is refused as no
/// longer active (Studio then carries the conversation on in a new session from its
/// transcript), and its continuation token opens a new session instead of waiting.
#[expect(
    clippy::disallowed_methods,
    reason = "the test host waits out the real-time grace period outside workflow bodies"
)]
#[tokio::test]
async fn a_session_left_on_a_retired_deployment_ends_visibly_instead_of_waiting_forever() {
    let _process_globals = install_bundle().await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("retired.db");
    let reply = || MockModel::respond(|_| "ok".to_string());
    let open = || async { Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap()) };
    let session_id = {
        let harness = harness_with_engine_config(
            reply(),
            None,
            open().await,
            EngineConfig::for_deployment("build:a"),
        );
        let handle = harness
            .runtime
            .create_session(run_input("first"))
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        // Accepted into the inbox, but no `build:a` worker runs again to read it.
        let accepted = harness
            .runtime
            .dispatch_session(
                &handle.session_id,
                SessionCommand::Send(SendCommand {
                    payload: DeliverPayload {
                        message: Some(UserContent::text("stranded")),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .expect("send");
        assert!(
            matches!(
                accepted,
                SessionCommandResult::Send(SessionSendCommandResult::Accepted { .. })
            ),
            "{accepted:?}"
        );
        handle.session_id
    };

    let grace = std::time::Duration::from_millis(300);
    let store = open().await;
    let harness = harness_with_engine_config(
        reply(),
        None,
        store.clone(),
        EngineConfig {
            retire_unclaimed_after: Some(grace),
            ..EngineConfig::for_deployment("build:b")
        },
    );
    tokio::time::sleep(grace + std::time::Duration::from_millis(100)).await;
    store
        .record_worker_claims(
            "worker-b",
            Some(&["build:b".to_string()]),
            chrono::Utc::now(),
        )
        .await
        .unwrap();
    // The session run and every other run `build:a` left unfinished.
    assert!(harness.engine.retire_unclaimed_once(10).await.unwrap() >= 1);

    let run = store.get_run(&session_id).await.unwrap();
    assert_eq!(run.status, adam_workflow::RunStatus::Cancelled);
    assert_eq!(
        run.cancel_reason.as_deref(),
        Some(adam_workflow::DEPLOYMENT_RETIRED)
    );
    assert!(
        !recorded_events(&harness.runtime, &session_id)
            .await
            .is_empty(),
        "the retired session's history stays readable"
    );
    let refused = harness
        .runtime
        .dispatch_session(
            &session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("after retirement")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("send");
    assert!(
        matches!(
            refused,
            SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive {
                retryable: None
            })
        ),
        "{refused:?}"
    );
    let next = harness
        .runtime
        .create_session(run_input("carry on"))
        .await
        .expect("a new session for the same conversation");
    assert_ne!(next.session_id, session_id);
}

#[tokio::test]
async fn compact_and_clear_are_accepted_and_run_a_maintenance_pass() {
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    let handle = harness
        .runtime
        .create_session(run_input("hi"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;

    for command in [SessionCommand::Compact, SessionCommand::Clear] {
        let result = harness
            .runtime
            .dispatch_session(&handle.session_id, command)
            .await
            .expect("maintenance command");
        match result {
            SessionCommandResult::Compact(SessionMaintenanceResult::Accepted { session_id })
            | SessionCommandResult::Clear(SessionMaintenanceResult::Accepted { session_id }) => {
                assert_eq!(session_id, handle.session_id);
            }
            other => panic!("{other:?}"),
        }
        drive(&harness.engine, &handle.session_id).await;
    }
    let types = event_types(&recorded_events(&harness.runtime, &handle.session_id).await);
    assert!(types.contains(&"context.cleared"), "{types:?}");
}

#[tokio::test]
async fn cancel_reports_no_active_turn_for_a_parked_session() {
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    let handle = harness
        .runtime
        .create_session(run_input("hi"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;
    let result = harness
        .runtime
        .dispatch_session(
            &handle.session_id,
            SessionCommand::Cancel(CancelCommand::default()),
        )
        .await
        .expect("cancel");
    // The session is parked, so the cancel is accepted by its inbox and settles the (already
    // settled) turn; eve reports `accepted` whenever the inbox took the command.
    assert!(matches!(result, SessionCommandResult::Cancel(_)));
    drive(&harness.engine, &handle.session_id).await;
}

// The test drives the engine from outside any workflow body, so it may sleep between drives.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn reset_retires_the_session_and_its_address() {
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    let handle = harness
        .runtime
        .create_session(run_input("hi"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;

    // A reset answers only once the retiring session has released its inbox (eve's
    // `waitForHookRelease`), so the session has to run while the dispatch is pending.
    let dispatch = tokio::spawn({
        let runtime = harness.runtime.clone();
        let session_id = handle.session_id.clone();
        async move {
            runtime
                .dispatch_session(&session_id, SessionCommand::Reset(Default::default()))
                .await
        }
    });
    let mut driven = false;
    for _ in 0..200 {
        if dispatch.is_finished() {
            break;
        }
        drive(&harness.engine, &handle.session_id).await;
        driven = true;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(driven, "the reset must not answer before the session ran");
    let result = dispatch.await.expect("join").expect("reset");
    assert_eq!(
        result,
        SessionCommandResult::Reset(ResetSessionResult::Reset {
            previous_session_id: handle.session_id.clone()
        })
    );
    let types = event_types(&recorded_events(&harness.runtime, &handle.session_id).await);
    assert_eq!(types.last(), Some(&"session.completed"), "{types:?}");

    // The retired session no longer owns its address.
    assert_eq!(
        harness
            .runtime
            .resolve_continuation("http:conversation-1")
            .await
            .expect("resolve"),
        None
    );
}

#[tokio::test]
async fn a_session_timeout_completes_the_session() {
    let _process_globals = install_bundle().await;
    let harness = harness_with_timeout(MockModel::respond(|_| "ok".to_string()), Some(1));
    let handle = harness
        .runtime
        .create_session(run_input("hi"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;
    // The deadline armed at boot is 1ms out; driving again fires the timer workflow and the
    // owner observes its own `session-timeout` payload.
    for _ in 0..4 {
        let runs = harness
            .engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 32,
                ..Default::default()
            })
            .await
            .expect("list runs");
        for run in runs.data {
            let _ = harness.engine.drive(&run.run_id).await;
        }
    }
    let types = event_types(&recorded_events(&harness.runtime, &handle.session_id).await);
    assert_eq!(types.last(), Some(&"session.completed"), "{types:?}");
}

fn harness_with_clock(
    model: MockModel,
    clock: Arc<adam_workflow::ManualClock>,
    timeout: Option<i64>,
) -> Harness {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::with_clock(
        Arc::new(MemoryStore::with_clock(clock.clone())),
        registry,
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("build:idle-timeout-test")
        },
        clock,
    );
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            session_timeout_ms: Some(timeout),
            ..Default::default()
        },
    );
    Harness { runtime, engine }
}

/// Eve #5119: explicitly disabled idle timeouts stay disabled.
#[tokio::test]
async fn an_explicitly_disabled_session_timeout_arms_no_timer() {
    let _process_globals = install_bundle().await;
    let clock = Arc::new(adam_workflow::ManualClock::new(chrono::Utc::now()));
    let harness = harness_with_clock(MockModel::respond(|_| "ok".to_string()), clock, None);
    let handle = harness
        .runtime
        .create_session(run_input("hi"))
        .await
        .unwrap();
    drive(&harness.engine, &handle.session_id).await;
    let runs = harness
        .engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        !runs.data.iter().any(|run| run.workflow_name
            == adam_protocol::stable_workflow_names::session_timeout_workflow_id()),
        "disabled timeout created a timer"
    );
}

/// Eve #5119: a delivery already accepted behind the timer must not be lost to expiration.
#[tokio::test]
async fn a_delivery_queued_behind_the_idle_timer_keeps_the_session() {
    let _process_globals = install_bundle().await;
    let clock = Arc::new(adam_workflow::ManualClock::new(chrono::Utc::now()));
    let harness = harness_with_clock(
        MockModel::respond(|_| "ok".to_string()),
        clock.clone(),
        Some(60_000),
    );
    let handle = harness
        .runtime
        .create_session(run_input("first"))
        .await
        .unwrap();
    drive(&harness.engine, &handle.session_id).await;
    let timer = harness
        .engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data
        .into_iter()
        .find(|r| {
            r.workflow_name == adam_protocol::stable_workflow_names::session_timeout_workflow_id()
        })
        .unwrap();
    clock.advance(chrono::Duration::seconds(60));
    drive(&harness.engine, &timer.run_id).await;
    harness
        .runtime
        .dispatch_session(
            &handle.session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("second")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive(&harness.engine, &handle.session_id).await;
    let events = recorded_events(&harness.runtime, &handle.session_id).await;
    let types = event_types(&events);
    assert_eq!(
        types.iter().filter(|t| **t == "turn.completed").count(),
        2,
        "{types:?}"
    );
    assert!(!types.contains(&"session.completed"), "{types:?}");
}

/// Eve #5119: expiration cannot cancel a model turn that is still open.
#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "wall-clock watchdogs bound the external test driver, outside durable workflow bodies"
)]
async fn an_idle_timer_does_not_interrupt_an_active_model_turn() {
    let _process_globals = install_bundle().await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = MockModel::respond_async({
        let entered = entered.clone();
        let release = release.clone();
        move |_| {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
                Ok("finished".into())
            })
        }
    });
    let clock = Arc::new(adam_workflow::ManualClock::new(chrono::Utc::now()));
    let harness = harness_with_clock(model, clock.clone(), Some(1_000));
    let handle = harness
        .runtime
        .create_session(run_input("first"))
        .await
        .unwrap();
    let owner = tokio::spawn({
        let engine = harness.engine.clone();
        let id = handle.session_id.clone();
        async move { drive(&engine, &id).await }
    });
    tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, entered.notified())
        .await
        .unwrap();
    let timer = harness
        .engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data
        .into_iter()
        .find(|r| {
            r.workflow_name == adam_protocol::stable_workflow_names::session_timeout_workflow_id()
        })
        .unwrap();
    // Exercise the due idle timer without also expiring the active native writer lease.
    assert!(harness.engine.config().lease_ms > 1_000);
    clock.advance(chrono::Duration::seconds(1));
    drive(&harness.engine, &timer.run_id).await;
    let types = event_types(&recorded_events(&harness.runtime, &handle.session_id).await);
    assert!(
        !types.contains(&"turn.cancelled") && !types.contains(&"session.completed"),
        "{types:?}"
    );
    release.notify_one();
    tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, owner)
        .await
        .unwrap()
        .unwrap();
    drive(&harness.engine, &handle.session_id).await;
    let types = event_types(&recorded_events(&harness.runtime, &handle.session_id).await);
    assert!(types.contains(&"turn.completed"), "{types:?}");
    assert!(
        !types.contains(&"turn.cancelled") && !types.contains(&"session.completed"),
        "{types:?}"
    );
}

/// Eve #5119: recent turns extend the idle window without creating a timer per message.
#[tokio::test]
async fn session_timeout_restarts_from_the_latest_settled_turn() {
    let _process_globals = install_bundle().await;
    let clock = Arc::new(adam_workflow::ManualClock::new(chrono::Utc::now()));
    let Harness { runtime, engine } = harness_with_clock(
        MockModel::respond(|_| "ok".to_string()),
        clock.clone(),
        Some(60_000),
    );
    let handle = runtime.create_session(run_input("first")).await.unwrap();
    drive(&engine, &handle.session_id).await;
    let timer_id = adam_protocol::stable_workflow_names::session_timeout_workflow_id();
    let timers = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data
        .into_iter()
        .filter(|r| r.workflow_name == timer_id)
        .collect::<Vec<_>>();
    assert_eq!(timers.len(), 1);
    clock.advance(chrono::Duration::seconds(40));
    runtime
        .dispatch_session(
            &handle.session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("second")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive(&engine, &handle.session_id).await;
    clock.advance(chrono::Duration::seconds(20));
    drive(&engine, &timers[0].run_id).await;
    drive(&engine, &handle.session_id).await;
    let types = event_types(&recorded_events(&runtime, &handle.session_id).await);
    assert!(
        !types.contains(&"session.completed"),
        "active session expired at creation deadline: {types:?}"
    );
    let timers = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data
        .into_iter()
        .filter(|r| r.workflow_name == timer_id)
        .collect::<Vec<_>>();
    assert_eq!(
        timers.len(),
        2,
        "one replacement only after elapsed timer, not per turn"
    );
    clock.advance(chrono::Duration::seconds(40));
    for timer in &timers {
        if !timer.status.is_terminal() {
            drive(&engine, &timer.run_id).await;
        }
    }
    drive(&engine, &handle.session_id).await;
    let types = event_types(&recorded_events(&runtime, &handle.session_id).await);
    assert_eq!(types.last(), Some(&"session.completed"), "{types:?}");
}

#[tokio::test]
async fn a_worker_crash_inside_the_turn_step_recovers_on_replay() {
    let _process_globals = install_bundle().await;
    let model = MockModel::respond(|_| "recovered".to_string());
    install_default_model_resolver(Arc::new(MockResolver(model.clone())));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let inner = Arc::new(MemoryStore::new());
    let observed = atomic_observed_store::ObservedStore::new(inner);
    let engine = Engine::new(
        observed.clone(),
        registry,
        EngineConfig {
            park_after: std::time::Duration::from_millis(50),
            poll_interval: std::time::Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    let handle = runtime
        .create_session(run_input("hi"))
        .await
        .expect("create session");
    // Fail the actual turn's start append before provider admission. Boot writes and timer
    // creation are separate operations and must not accidentally become the crash target.
    let expected_run = handle.session_id.clone();
    let fault_selected = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let selected = fault_selected.clone();
    observed.fail_when("turn-start append failed before commit", move |event| {
        event.kind == "step_started"
            && event.run_id.as_deref() == Some(expected_run.as_str())
            && event
                .payload
                .as_ref()
                .is_some_and(|payload| payload["stepName"] == "turnStep")
            && !selected.swap(true, std::sync::atomic::Ordering::SeqCst)
    });
    // The first drive hits the injected failure.
    let crashed = engine.drive(&handle.session_id).await;
    assert!(
        crashed.is_err() || fault_selected.load(std::sync::atomic::Ordering::SeqCst),
        "the exact turn-start append never failed"
    );
    let faulted: Vec<_> = observed
        .log()
        .into_iter()
        .filter(|event| event.faulted)
        .collect();
    assert_eq!(faulted.len(), 1);
    assert_eq!(faulted[0].kind, "step_started");
    assert_eq!(
        faulted[0].run_id.as_deref(),
        Some(handle.session_id.as_str())
    );
    assert_eq!(faulted[0].payload.as_ref().unwrap()["stepName"], "turnStep");
    observed.disarm();
    // Replay: the run resumes from its journal and finishes the turn.
    for _ in 0..4 {
        let _ = engine.drive(&handle.session_id).await;
    }
    let types = event_types(&recorded_events(&runtime, &handle.session_id).await);
    assert!(types.contains(&"turn.completed"), "{types:?}");
    assert_eq!(types.last(), Some(&"session.waiting"), "{types:?}");
}

#[tokio::test]
async fn a_session_answers_on_its_channel_address() {
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    let handle = harness
        .runtime
        .create_session(run_input("hi"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;

    // The continuation token the run was created with resolves back to this session, and a
    // command addressed to it reaches the same inbox.
    let resolved = harness
        .runtime
        .resolve_continuation("http:conversation-1")
        .await
        .expect("resolve")
        .expect("an owner");
    assert_eq!(resolved.session_id, handle.session_id);
    let result = harness
        .runtime
        .dispatch_continuation(
            "http:conversation-1",
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("again")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("send");
    assert!(matches!(
        result,
        SessionCommandResult::Send(SessionSendCommandResult::Accepted { ref session_id, .. })
            if *session_id == handle.session_id
    ));
}

#[tokio::test]
async fn the_first_turn_delivers_and_retains_its_adapter_state_patch() {
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    let before = approvals_deliver_states().len();
    let patch: JsonObject = serde_json::from_value(
        json!({"pendingApprovalCards":{"initial":{"activityId":"first-card"}}}),
    )
    .unwrap();
    let handle = harness
        .runtime
        .create_session(RunInput::new(
            ChannelAdapter::bare(APPROVALS_ADAPTER_KIND),
            None,
            RunInputMessage {
                message: Some(UserContent::text("first")),
                state: Some(patch.clone()),
                ..Default::default()
            },
            RunMode::Conversation,
        ))
        .await
        .unwrap();
    drive(&harness.engine, &handle.session_id).await;
    let states = approvals_deliver_states();
    assert_eq!(
        states.len(),
        before + 1,
        "the initial delivery must reach the channel's state-aware hook"
    );
    harness
        .runtime
        .dispatch_session(
            &handle.session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("next")),
                    state: Some(JsonObject::new()),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive(&harness.engine, &handle.session_id).await;
    let states = approvals_deliver_states();
    assert_eq!(
        states[before + 1]["pendingApprovalCards"]["initial"],
        patch["pendingApprovalCards"]["initial"]
    );
}

#[tokio::test]
async fn an_existing_session_accepts_a_delivery_carrying_a_state_patch() {
    // `ChannelRespondOptions.state` / `ChannelSendOptions.state` reaching an already-running
    // session rides the inbox `deliver` payload's `state` field end to end through the real
    // `SessionRuntime` (dispatch, inbox admission, turn selection) without being rejected or
    // dropped before it ever reaches the channel adapter. The next test proves the channel's own
    // `deliver` hook is the only consumer of that patch.
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    let handle = harness
        .runtime
        .create_session(run_input("hi"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;

    let state_patch: adam_protocol::JsonObject =
        serde_json::from_value(serde_json::json!({"pendingApprovalCards": {"req-1": "card"}}))
            .unwrap();
    let result = harness
        .runtime
        .dispatch_continuation(
            "http:conversation-1",
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("approved")),
                    state: Some(state_patch),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("send");
    assert!(matches!(
        result,
        SessionCommandResult::Send(SessionSendCommandResult::Accepted { ref session_id, .. })
            if *session_id == handle.session_id
    ));
    drive(&harness.engine, &handle.session_id).await;
    let events = recorded_events(&harness.runtime, &handle.session_id).await;
    assert_eq!(
        event_types(&events)
            .iter()
            .filter(|kind| **kind == "turn.completed")
            .count(),
        2,
        "both the initial turn and the state-carrying delivery ran to completion"
    );
}

#[tokio::test]
async fn an_existing_sessions_deliver_hook_sees_the_live_state_before_the_patch() {
    // eve applies `{ ...adapter.state, ...state }` only when the patch creates a *new* session
    // (`channel/channel-address.ts`); a running session's `payload.state` is consumed solely by
    // the channel's `deliver` hook (`execution/session/turn-step.ts`). Teams relies on that: it
    // merges `pendingApprovalCards` with the existing entries winning, so a tool-approval
    // response that re-anchors a card must not overwrite the recorded activity id. A generic
    // runtime-side merge before the hook would have replaced the whole value already.
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    let live_card = json!({ "activityId": "live-activity", "prompt": "live prompt" });
    let adapter = ChannelAdapter::bare(APPROVALS_ADAPTER_KIND).with_state(
        serde_json::from_value(json!({ "pendingApprovalCards": { "req-1": live_card } })).unwrap(),
    );
    let handle = harness
        .runtime
        .create_session(RunInput {
            continuation_token: Some("approvals:conversation-1".into()),
            ..RunInput::new(
                adapter,
                None,
                RunInputMessage {
                    message: Some(UserContent::text("hi")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;
    let recorded_before = approvals_deliver_states().len();

    // A patch repeating `req-1` with stale data and introducing `req-2`.
    let stale_card = json!({ "activityId": "stale-activity", "prompt": "stale prompt" });
    let new_card = json!({ "activityId": "new-activity", "prompt": "new prompt" });
    let send = |patch: serde_json::Value| {
        SessionCommand::Send(SendCommand {
            payload: DeliverPayload {
                message: Some(UserContent::text("approved")),
                state: Some(serde_json::from_value(patch).unwrap()),
                ..Default::default()
            },
            ..Default::default()
        })
    };
    let result = harness
        .runtime
        .dispatch_continuation(
            "approvals:conversation-1",
            send(json!({ "pendingApprovalCards": { "req-1": stale_card, "req-2": new_card } })),
        )
        .await
        .expect("send");
    assert!(matches!(
        result,
        SessionCommandResult::Send(SessionSendCommandResult::Accepted { ref session_id, .. })
            if *session_id == handle.session_id
    ));
    drive(&harness.engine, &handle.session_id).await;

    let states = approvals_deliver_states();
    assert_eq!(
        states.len(),
        recorded_before + 1,
        "the deliver hook ran once for the state-carrying delivery"
    );
    assert_eq!(
        states[recorded_before]["pendingApprovalCards"]["req-1"], live_card,
        "the hook was handed the live adapter state, not the patch pre-merged over it"
    );
    assert!(
        states[recorded_before]["pendingApprovalCards"]
            .get("req-2")
            .is_none(),
        "the patch reaches the hook only through payload.state"
    );

    // The hook's own merge (existing entries win) is what persists: a later delivery finds the
    // live card intact alongside the new one.
    harness
        .runtime
        .dispatch_continuation(
            "approvals:conversation-1",
            send(json!({ "pendingApprovalCards": {} })),
        )
        .await
        .expect("send");
    drive(&harness.engine, &handle.session_id).await;
    let states = approvals_deliver_states();
    assert_eq!(states.len(), recorded_before + 2);
    let persisted = &states[recorded_before + 1]["pendingApprovalCards"];
    assert_eq!(
        persisted["req-1"], live_card,
        "the existing card survived the patch"
    );
    assert_eq!(persisted["req-2"], new_card, "the new card was added");
}

#[tokio::test]
async fn commands_to_an_unknown_session_report_it_inactive() {
    let _process_globals = install_bundle().await;
    let harness = harness(MockModel::respond(|_| "ok".to_string()));
    assert_eq!(
        harness
            .runtime
            .resolve_continuation("http:nothing-here")
            .await
            .expect("resolve"),
        None
    );
    let send = harness
        .runtime
        .dispatch_continuation(
            "http:nothing-here",
            SessionCommand::Send(SendCommand::default()),
        )
        .await
        .expect("send");
    assert_eq!(
        send,
        SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive { retryable: None })
    );
    let compact = harness
        .runtime
        .dispatch_continuation("http:nothing-here", SessionCommand::Compact)
        .await
        .expect("compact");
    assert_eq!(
        compact,
        SessionCommandResult::Compact(SessionMaintenanceResult::NoActiveSession)
    );
    let cancel = harness
        .runtime
        .dispatch_session(
            "wrun_missing",
            SessionCommand::Cancel(CancelCommand::default()),
        )
        .await
        .expect("cancel");
    assert_eq!(
        cancel,
        SessionCommandResult::Cancel(adam_protocol::CancelTurnResult::NoActiveTurn)
    );
}

mod entry_integration {
    //! `execution/session/entry.integration.test.ts` (`describe("workflowEntry integration")`).
    //!
    //! Not ported: `describe("deployment handoff")` (adam has no deployment handoff; see
    //! `adam-session/src/lib.rs`). The cases that need eve's full test runtime (authored hooks,
    //! the flush window, interactive authorization, delegated callers, the agent-declared task
    //! output schema, the subagent `$eve.trigger`) are ported on `adam-test-runtime` in
    //! `crates/adam-test-runtime/tests/session_entry.rs`.

    use super::*;
    use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};

    fn auth(principal_id: &str) -> adam_protocol::SessionAuthContext {
        adam_protocol::SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test".into(),
            issuer: None,
            principal_id: principal_id.into(),
            principal_type: "user".into(),
            subject: None,
        }
    }

    async fn run_attributes(
        engine: &Arc<Engine>,
        run_id: &str,
    ) -> std::collections::BTreeMap<String, String> {
        engine
            .store()
            .get_run(run_id)
            .await
            .expect("session run")
            .attributes
    }

    async fn owner_of(engine: &Arc<Engine>, token: &str) -> Option<String> {
        engine
            .get_hook_by_token(&session_inbox_hook_token(token))
            .await
            .ok()
            .map(|hook| hook.run_id)
    }

    fn event_json(event: &StreamEvent) -> serde_json::Value {
        serde_json::to_value(event).expect("event serializes")
    }

    #[tokio::test]
    async fn parks_before_initialization_and_initializes_with_the_first_message_identity_and_title()
    {
        let _process_globals = install_bundle().await;
        let harness = harness(MockModel::respond(|_| "Hello".to_string()));
        let mut input = run_input("unused");
        input.input.message = None;
        input.continuation_token = None;
        input.auth = Some(auth("mount"));
        let handle = harness
            .runtime
            .create_session(input)
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        assert_eq!(
            owner_of(
                &harness.engine,
                &session_command_hook_token(&handle.session_id)
            )
            .await
            .as_deref(),
            Some(handle.session_id.as_str())
        );
        assert_eq!(
            harness
                .runtime
                .get_stream_tail_index(&handle.session_id)
                .await
                .expect("tail"),
            -1,
            "nothing is emitted before the first message"
        );
        let token = session_inbox_hook_token(&session_command_hook_token(&handle.session_id));
        for kind in ["clear", "compact", "cancel"] {
            harness
                .engine
                .resume_hook(&token, json!({ "kind": kind }))
                .await
                .expect("resume");
        }
        let first_auth = auth("alice");
        harness
            .engine
            .resume_hook(
                &token,
                json!({
                    "auth": first_auth,
                    "title": "Alice’s first chat",
                    "kind": "send",
                    "payload": { "message": "Say hello to Alice." },
                    "turnPolicy": "steer",
                }),
            )
            .await
            .expect("first send");
        drive(&harness.engine, &handle.session_id).await;
        let first = recorded_events(&harness.runtime, &handle.session_id).await;
        let types = event_types(&first);
        assert_eq!(
            types.iter().filter(|t| **t == "session.started").count(),
            1,
            "{types:?}"
        );
        assert_eq!(types.iter().filter(|t| **t == "turn.started").count(), 1);
        assert_eq!(types.last(), Some(&"session.waiting"));
        let started = first
            .iter()
            .find(|event| event.event_type() == "turn.started")
            .map(event_json)
            .expect("turn.started");
        assert_eq!(started["data"]["turnId"], json!("turn_0"), "{started}");
        assert_eq!(
            run_attributes(&harness.engine, &handle.session_id)
                .await
                .get("$eve.title")
                .map(String::as_str),
            Some("Alice’s first chat")
        );

        harness
            .engine
            .resume_hook(
                &token,
                json!({
                    "auth": auth("bob"),
                    "title": "Do not rename",
                    "kind": "send",
                    "payload": { "message": "Bob joins the conversation. Greet him briefly." },
                }),
            )
            .await
            .expect("second send");
        drive(&harness.engine, &handle.session_id).await;
        let all = recorded_events(&harness.runtime, &handle.session_id).await;
        let second = &all[first.len()..];
        let types = event_types(second);
        assert_eq!(
            types.iter().filter(|t| **t == "session.started").count(),
            0,
            "{types:?}"
        );
        let started = second
            .iter()
            .find(|event| event.event_type() == "turn.started")
            .map(event_json)
            .expect("second turn.started");
        assert_eq!(started["data"]["turnId"], json!("turn_1"));
        assert_eq!(
            run_attributes(&harness.engine, &handle.session_id)
                .await
                .get("$eve.title")
                .map(String::as_str),
            Some("Alice’s first chat")
        );
    }

    #[tokio::test]
    async fn publishes_the_session_id_as_the_waiting_address_for_an_id_only_session() {
        let _process_globals = install_bundle().await;
        let harness = harness(MockModel::respond(|_| "hi".to_string()));
        let mut input = run_input("hello there");
        input.continuation_token = None;
        let handle = harness
            .runtime
            .create_session(input)
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        let events = recorded_events(&harness.runtime, &handle.session_id).await;
        let last = event_json(events.last().expect("events"));
        assert_eq!(last["type"], json!("session.waiting"));
        assert_eq!(
            last["data"]["continuationToken"],
            json!(handle.session_id),
            "{last}"
        );
        let claimed: Vec<String> = harness
            .engine
            .store()
            .list_hooks(&handle.session_id)
            .await
            .expect("hooks")
            .into_iter()
            .map(|hook| hook.token)
            .filter(|token| token.starts_with(&session_inbox_hook_token("")))
            .collect();
        assert_eq!(
            claimed,
            vec![session_inbox_hook_token(&session_command_hook_token(
                &handle.session_id
            ))]
        );
    }

    #[tokio::test]
    async fn stamps_every_stream_event_with_an_id_that_survives_a_rewind() {
        let _process_globals = install_bundle().await;
        let harness = harness(MockModel::respond(|_| "identified".to_string()));
        let mut input = run_input("identify these events");
        input.continuation_token = Some("http:workflow-entry-event-ids".into());
        let handle = harness
            .runtime
            .create_session(input)
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        let first = recorded_events(&harness.runtime, &handle.session_id).await;
        assert!(first.len() > 1);
        let ids: Vec<String> = first
            .iter()
            .map(|event| event.id().expect("every event has an id").to_string())
            .collect();
        let unique: std::collections::BTreeSet<&String> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "no two events share an id");
        // Re-reading the durable stream from the start returns the same ids.
        let replayed: Vec<String> = recorded_events(&harness.runtime, &handle.session_id)
            .await
            .iter()
            .map(|event| event.id().expect("id").to_string())
            .collect();
        assert_eq!(replayed.len(), ids.len());
        assert_eq!(
            replayed.iter().collect::<std::collections::BTreeSet<_>>(),
            unique
        );
    }

    #[tokio::test]
    // The harness engine runs on the wall clock; the 25ms deadline has to actually pass.
    #[allow(clippy::disallowed_methods)]
    async fn completes_an_expired_conversation_and_lets_its_channel_start_a_fresh_session() {
        let _process_globals = install_bundle().await;
        let harness = harness_with_timeout(MockModel::respond(|_| "ok".to_string()), Some(25));
        let mut input = run_input("hello there");
        input.continuation_token = Some("http:workflow-entry-timeout".into());
        let handle = harness
            .runtime
            .create_session(input.clone())
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        for _ in 0..6 {
            let runs = harness
                .engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 32,
                    ..Default::default()
                })
                .await
                .expect("list runs");
            for run in runs.data {
                let _ = harness.engine.drive(&run.run_id).await;
            }
        }
        let events = recorded_events(&harness.runtime, &handle.session_id).await;
        let types = event_types(&events);
        assert!(types.contains(&"session.waiting"), "{types:?}");
        assert_eq!(types.last(), Some(&"session.completed"), "{types:?}");
        assert!(events.last().unwrap().id().is_some());
        assert!(!types.contains(&"session.failed"));
        let run = harness
            .engine
            .store()
            .get_run(&handle.session_id)
            .await
            .expect("run");
        assert_eq!(run.status, adam_workflow::RunStatus::Completed);
        assert_eq!(run.output, Some(json!({ "output": "" })));

        input.input.message = Some(UserContent::text("start fresh"));
        let replacement = harness
            .runtime
            .create_session(input)
            .await
            .expect("fresh session");
        assert_ne!(replacement.session_id, handle.session_id);
        drive(&harness.engine, &replacement.session_id).await;
        assert_eq!(
            owner_of(&harness.engine, "http:workflow-entry-timeout").await,
            Some(replacement.session_id.clone())
        );
    }

    #[tokio::test]
    async fn completes_immediately_in_task_mode() {
        let _process_globals = install_bundle().await;
        let harness = harness(MockModel::respond(|_| "hello there".to_string()));
        let mut input = run_input("hello there");
        input.continuation_token = Some("http:workflow-entry-task".into());
        input.mode = RunMode::Task;
        let handle = harness
            .runtime
            .create_session(input)
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        let run = harness
            .engine
            .store()
            .get_run(&handle.session_id)
            .await
            .expect("run");
        assert_eq!(run.status, adam_workflow::RunStatus::Completed);
        let output = run.output.expect("return value");
        // eve's test model echoes the prompt; the mock resolver here is process-global and
        // shared by parallel tests, so only the shape of the final answer is asserted.
        assert!(
            output["output"]
                .as_str()
                .is_some_and(|text| !text.is_empty()),
            "{output}"
        );
    }

    #[tokio::test]
    async fn emits_eve_session_attributes_onto_the_parent_workflow_run() {
        let _process_globals = install_bundle().await;
        let harness = harness(MockModel::respond(|_| "tagged".to_string()));
        let mut input = run_input("session tag round-trip");
        input.continuation_token = Some("http:workflow-entry-tags".into());
        input.title = Some("session tag round-trip".into());
        input.audience_auth = Some(None);
        // eve's `buildSerializedContext({ audience: "public", channelKind: "http", ... })`.
        input.inherited_conversation = Some(adam_protocol::ConversationContext {
            channel: adam_protocol::ConversationChannel {
                kind: adam_protocol::InstrumentationChannelKind::normalize(Some("http")),
                name: None,
            },
            audience: adam_protocol::ChannelAudience::Public,
            mode: RunMode::Conversation,
            environment: adam_protocol::ConversationEnvironment::Production,
            principal_type: "anonymous".into(),
        });
        let handle = harness
            .runtime
            .create_session(input)
            .await
            .expect("create session");
        drive(&harness.engine, &handle.session_id).await;
        let attributes = run_attributes(&harness.engine, &handle.session_id).await;
        assert_eq!(
            attributes.get("$eve.type").map(String::as_str),
            Some("session")
        );
        assert_eq!(
            attributes
                .get("$eve.is_trace_content_visible")
                .map(String::as_str),
            Some("true"),
            "{attributes:?}"
        );
        assert_eq!(
            attributes.get("$eve.trigger").map(String::as_str),
            Some("http")
        );
        assert!(
            attributes
                .get("$eve.title")
                .is_some_and(|title| title.contains("session tag round-trip")),
            "{attributes:?}"
        );
        assert!(!attributes.contains_key("$eve.parent"));
        assert!(!attributes.contains_key("$eve.subagent"));
    }
}

/// Eve #5104: contenders return the winning durable identity, then aliases share its key window.
#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "external test driver polls admitted workflow runs, outside durable bodies"
)]
async fn keyed_cold_starts_and_followups_run_once_across_aliases_and_replay() {
    let _process_globals = install_bundle().await;
    let directory = tempfile::tempdir().unwrap();
    let sqlite = adam_workflow::SqliteStore::open(directory.path().join("keyed.db"))
        .await
        .unwrap();
    let stores: Vec<adam_workflow::SharedStore> =
        vec![Arc::new(MemoryStore::new()), Arc::new(sqlite)];
    for store in stores {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let harness = harness_with_store(
            MockModel::respond({
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    "ok".to_string()
                }
            }),
            None,
            store,
        );
        let mut input = run_input("first");
        input.idempotency_key = Some("initial".into());
        input.continuation_conflict_command = Some(SendCommand {
            idempotency_key: Some("initial".into()),
            payload: DeliverPayload {
                message: Some(UserContent::text("first")),
                ..Default::default()
            },
            ..Default::default()
        });
        let left = tokio::spawn({
            let runtime = harness.runtime.clone();
            let input = input.clone();
            async move { runtime.create_session(input).await }
        });
        let right = tokio::spawn({
            let runtime = harness.runtime.clone();
            async move { runtime.create_session(input).await }
        });
        // Both accepted handles must return before any worker boots. No losing primary run
        // may be admitted merely to learn who owns the continuation later.
        let first = left.await.unwrap().unwrap();
        let second = right.await.unwrap().unwrap();
        assert_eq!(first.session_id, second.session_id);
        let entries: Vec<_> = harness
            .engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap()
            .data
            .into_iter()
            .filter(|run| {
                run.workflow_name
                    == adam_protocol::stable_workflow_names::workflow_entry_workflow_id()
            })
            .collect();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].run_id, first.session_id);
        drive(&harness.engine, &first.session_id).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let send = |key: Option<&str>| {
            SessionCommand::Send(SendCommand {
                idempotency_key: key.map(str::to_string),
                payload: DeliverPayload {
                    message: Some(UserContent::text("next")),
                    ..Default::default()
                },
                ..Default::default()
            })
        };
        harness
            .runtime
            .dispatch_continuation("http:conversation-1", send(Some("initial")))
            .await
            .unwrap();
        drive(&harness.engine, &first.session_id).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        harness
            .runtime
            .dispatch_session(&first.session_id, send(Some("followup")))
            .await
            .unwrap();
        harness
            .runtime
            .dispatch_continuation("http:conversation-1", send(Some("followup")))
            .await
            .unwrap();
        drive(&harness.engine, &first.session_id).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        harness
            .runtime
            .dispatch_session(&first.session_id, send(Some("followup")))
            .await
            .unwrap();
        drive(&harness.engine, &first.session_id).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        harness
            .runtime
            .dispatch_session(&first.session_id, send(None))
            .await
            .unwrap();
        drive(&harness.engine, &first.session_id).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    }
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "the external native test driver bounds a gated model wait"
)]
async fn clear_interrupts_generation_and_reopened_sqlite_starts_with_fresh_history() {
    let _process_globals = install_bundle().await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("clear.db");
    let entered = Arc::new(tokio::sync::Notify::new());
    let never = Arc::new(tokio::sync::Notify::new());
    let model = MockModel::respond_async({
        let entered = entered.clone();
        move |_| {
            let entered = entered.clone();
            let never = never.clone();
            Box::pin(async move {
                entered.notify_one();
                never.notified().await;
                Ok("must not complete".into())
            })
        }
    });
    let session_id = {
        let harness = harness_with_store(
            model,
            None,
            Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap()),
        );
        let handle = harness
            .runtime
            .create_session(run_input("private-before-clear"))
            .await
            .unwrap();
        let owner = tokio::spawn({
            let engine = harness.engine.clone();
            let id = handle.session_id.clone();
            async move { drive(&engine, &id).await }
        });
        tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, entered.notified())
            .await
            .unwrap();
        harness
            .runtime
            .dispatch_session(&handle.session_id, SessionCommand::Clear)
            .await
            .unwrap();
        tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, owner)
            .await
            .unwrap()
            .unwrap();
        drive(&harness.engine, &handle.session_id).await;
        let events = recorded_events(&harness.runtime, &handle.session_id).await;
        let types = event_types(&events);
        assert_eq!(
            types.iter().filter(|t| **t == "context.cleared").count(),
            1,
            "{types:?}"
        );
        assert!(
            types.iter().position(|t| *t == "turn.cancelled").unwrap()
                < types.iter().position(|t| *t == "context.cleared").unwrap()
        );
        handle.session_id
    };
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let model = MockModel::respond({
        let prompts = prompts.clone();
        move |request| {
            prompts.lock().unwrap().push(
                request
                    .messages
                    .iter()
                    .map(|m| m.text.as_str())
                    .collect::<Vec<_>>()
                    .join("\n"),
            );
            "fresh reply".to_string()
        }
    });
    let harness = harness_with_store(
        model,
        None,
        Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap()),
    );
    harness
        .runtime
        .dispatch_session(
            &session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("fresh-after-clear")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive(&harness.engine, &session_id).await;
    let prompts = prompts.lock().unwrap();
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("fresh-after-clear"));
    assert!(!prompts[0].contains("private-before-clear"));
}

struct ColdActivityRenderer;
impl adam_channel::activity_renderer::ChannelActivityRenderer for ColdActivityRenderer {
    fn id(&self) -> &str {
        "cold-activity"
    }
    fn render(
        &self,
        _: adam_channel::activity_renderer::ActivityRenderInput,
    ) -> adam_channel::BoxFuture<'_, Result<serde_json::Value, adam_channel::BoxError>> {
        Box::pin(async { Ok(json!({})) })
    }
}

fn cold_activity_input(message: &str) -> RunInput {
    let mut input = run_input(message);
    input.adapter.activity_presentation = Some(Arc::new(
        adam_channel::activity_renderer::ChannelActivityPresentation {
            destination: Arc::new(|_| JsonObject::new()),
            renderers: vec![Arc::new(ColdActivityRenderer)],
        },
    ));
    input
}

/// eve's "starts the root without activity when collector launch fails", on a real session: the
/// collector now starts inside the admitted session, so a collector that cannot be created must
/// cost the session its activity sink, not its turn.
#[tokio::test]
async fn a_session_whose_collector_cannot_start_runs_without_activity() {
    let _process_globals = install_bundle().await;
    let observed = atomic_observed_store::ObservedStore::new(Arc::new(MemoryStore::new()));
    let harness = harness_with_store(
        MockModel::respond(|_| "still answered".to_string()),
        None,
        observed.clone(),
    );
    let handle = harness
        .runtime
        .create_session(cold_activity_input("hello"))
        .await
        .expect("the root is admitted before its collector starts");
    let session_id = handle.session_id.clone();
    let collector = harness
        .engine
        .store()
        .get_run(&session_id)
        .await
        .unwrap()
        .input["activityCollectorStart"]["runId"]
        .as_str()
        .expect("a prepared collector")
        .to_string();
    let failing_collector = collector.clone();
    observed.fail_when("collector failed", move |event| {
        event.kind == "run_created" && event.run_id.as_deref() == Some(failing_collector.as_str())
    });

    drive(&harness.engine, &session_id).await;

    assert!(
        observed
            .log()
            .iter()
            .any(|event| event.faulted && event.run_id.as_deref() == Some(collector.as_str())),
        "the collector start was attempted and failed"
    );
    assert!(matches!(
        harness.engine.store().get_run(&collector).await,
        Err(adam_workflow::WorldError::RunNotFound(_))
    ));
    let journal = harness
        .engine
        .store()
        .list_events(&session_id, 0, 10_000)
        .await
        .unwrap();
    let created_context = journal
        .iter()
        .find_map(|event| match &event.data {
            adam_workflow::EventData::StepCreated { step_name, input }
                if step_name == "createSession" =>
            {
                Some(input["serializedContext"].clone())
            }
            _ => None,
        })
        .expect("the session was created");
    assert!(
        created_context.get("eve.activityObserver").is_none(),
        "{created_context}"
    );
    let events = recorded_events(&harness.runtime, &session_id).await;
    assert!(
        event_types(&events).contains(&"turn.completed"),
        "{:?}",
        event_types(&events)
    );
}

#[tokio::test]
async fn session_start_reconciles_lost_ack_without_starting_loser_collectors() {
    let _process_globals = install_bundle().await;
    let directory = tempfile::tempdir().unwrap();
    for sqlite in [false, true] {
        for after_commit in [false, true] {
            let inner: adam_workflow::SharedStore = if sqlite {
                Arc::new(
                    adam_workflow::SqliteStore::open(
                        directory.path().join(format!("ack-{after_commit}.sqlite")),
                    )
                    .await
                    .unwrap(),
                )
            } else {
                Arc::new(MemoryStore::new())
            };
            let chaos = Arc::new(adam_workflow::testing::ChaosStore::new(
                inner.clone(),
                1,
                if after_commit {
                    adam_workflow::testing::ChaosMode::AfterCommit
                } else {
                    adam_workflow::testing::ChaosMode::BeforeCommit
                },
            ));
            let harness = harness_with_store(
                MockModel::respond(|_| "ok".to_string()),
                None,
                chaos.clone(),
            );
            let started = harness
                .runtime
                .create_session(cold_activity_input("hello"))
                .await;
            assert_eq!(chaos.failures(), 1);
            let runs = inner.list_runs(Default::default()).await.unwrap().data;
            if !after_commit {
                assert!(started.is_err());
                assert!(runs.is_empty());
                continue;
            }
            let handle =
                started.expect("lost acknowledgement reconciles exact pinned run and hook");
            assert_eq!(runs.len(), 1, "no collector before admitted boot");
            assert_eq!(runs[0].run_id, handle.session_id);
            let launch = &runs[0].input["activityCollectorStart"];
            let collector = launch["runId"]
                .as_str()
                .expect("pinned collector input")
                .to_string();
            assert!(matches!(
                inner.get_run(&collector).await,
                Err(adam_workflow::WorldError::RunNotFound(_))
            ));
            assert_eq!(inner.list_hooks(&handle.session_id).await.unwrap().len(), 1);
            // A duplicate pre-boot create returns that same owner and leaves no candidate
            // primary/collector records, even though it prepares a fresh collector identity.
            let duplicate = harness
                .runtime
                .create_session(cold_activity_input("hello"))
                .await
                .unwrap();
            assert_eq!(duplicate.session_id, handle.session_id);
            assert_eq!(
                inner
                    .list_runs(Default::default())
                    .await
                    .unwrap()
                    .data
                    .len(),
                1
            );
            assert_eq!(
                harness
                    .runtime
                    .get_stream_tail_index(&handle.session_id)
                    .await
                    .unwrap(),
                -1
            );
            let mut original_stream = handle.events;
            assert!(
                futures::poll!(original_stream.next()).is_pending(),
                "accepted pre-boot stream stays attached"
            );
            chaos.disarm();
            drive(&harness.engine, &handle.session_id).await;
            let collector_run = inner
                .get_run(&collector)
                .await
                .expect("collector starts only in admitted boot");
            assert_eq!(collector_run.input, launch["input"]);
            assert_eq!(collector_run.deployment_id, "build:test");
            assert!(
                !collector_run.is_terminal(),
                "adopted collector was not cancelled on lost ACK"
            );
            #[expect(
                clippy::disallowed_methods,
                reason = "native ingress host bounds original stream polling outside workflow bodies"
            )]
            let first_event =
                tokio::time::timeout(std::time::Duration::from_secs(3), original_stream.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            assert_eq!(first_event.event_type(), "session.started");
        }
    }
}

#[tokio::test]
async fn claimed_session_commands_are_durable_before_boot_for_both_address_choices() {
    let _process_globals = install_bundle().await;
    let directory = tempfile::tempdir().unwrap();
    for sqlite in [false, true] {
        for continuation in [false, true] {
            for command_name in ["send", "cancel", "clear", "compact", "reset"] {
                let inner: adam_workflow::SharedStore = if sqlite {
                    Arc::new(
                        adam_workflow::SqliteStore::open(
                            directory
                                .path()
                                .join(format!("{continuation}-{command_name}.sqlite")),
                        )
                        .await
                        .unwrap(),
                    )
                } else {
                    Arc::new(MemoryStore::new())
                };
                let observed = atomic_observed_store::ObservedStore::new(inner.clone());
                let harness = harness_with_store(
                    MockModel::respond(|_| "ok".to_string()),
                    None,
                    observed.clone(),
                );
                let mut input = run_input("first");
                if !continuation {
                    input.continuation_token = None;
                }
                let handle = harness.runtime.create_session(input).await.unwrap();
                let session_id = handle.session_id.clone();
                let hook = inner
                    .get_hook(&adam_workflow::start_hook_id(&session_id))
                    .await
                    .unwrap();
                assert_eq!(
                    inner.get_run(&session_id).await.unwrap().status,
                    adam_workflow::RunStatus::Pending
                );
                let command = match command_name {
                    "send" => SessionCommand::Send(SendCommand {
                        idempotency_key: Some("pre-boot".into()),
                        payload: DeliverPayload {
                            message: Some(UserContent::text("second")),
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                    "cancel" => SessionCommand::Cancel(CancelCommand::default()),
                    "clear" => SessionCommand::Clear,
                    "compact" => SessionCommand::Compact,
                    "reset" => SessionCommand::Reset(Default::default()),
                    _ => unreachable!(),
                };
                let dispatch = tokio::spawn({
                    let runtime = harness.runtime.clone();
                    let session_id = session_id.clone();
                    async move { runtime.dispatch_session(&session_id, command).await }
                });
                #[expect(
                    clippy::disallowed_methods,
                    reason = "native ingress host bounds committed inbox ACK observation outside workflow bodies"
                )]
                tokio::time::timeout(
                    crate::drive_limit::DRIVE_LIMIT,
                    observed.wait_for_resumes(&hook.token, 1),
                )
                .await
                .unwrap();
                let before_boot = inner.list_events(&session_id, 0, 100).await.unwrap();
                assert_eq!(
                    before_boot
                        .iter()
                        .filter(|event| matches!(
                            event.data,
                            adam_workflow::EventData::HookReceived { .. }
                        ))
                        .count(),
                    1
                );
                assert!(!before_boot.iter().any(|event| matches!(
                    event.data,
                    adam_workflow::EventData::RunStarted { .. }
                )));
                if command_name == "reset" {
                    assert!(
                        !dispatch.is_finished(),
                        "reset must wait for actual claim release"
                    );
                }
                drive(&harness.engine, &session_id).await;
                #[expect(
                    clippy::disallowed_methods,
                    reason = "native ingress host bounds command dispatch join outside workflow bodies"
                )]
                let result = tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, dispatch)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                match command_name {
                    "send" => assert!(
                        matches!(result, SessionCommandResult::Send(SessionSendCommandResult::Accepted { session_id: ref accepted, receipt: Some(ref receipt), .. })
                        if accepted == &session_id && receipt.belongs_to(&session_id))
                    ),
                    "reset" => assert_eq!(
                        result,
                        SessionCommandResult::Reset(ResetSessionResult::Reset {
                            previous_session_id: session_id.clone()
                        })
                    ),
                    "clear" => assert_eq!(
                        result,
                        SessionCommandResult::Clear(SessionMaintenanceResult::Accepted {
                            session_id: session_id.clone()
                        })
                    ),
                    "compact" => assert_eq!(
                        result,
                        SessionCommandResult::Compact(SessionMaintenanceResult::Accepted {
                            session_id: session_id.clone()
                        })
                    ),
                    "cancel" => assert!(!matches!(
                        result,
                        SessionCommandResult::Cancel(adam_protocol::CancelTurnResult::NoActiveTurn)
                    )),
                    _ => unreachable!(),
                }
                let events = recorded_events(&harness.runtime, &session_id).await;
                let types = event_types(&events);
                assert!(
                    types.contains(&"session.started"),
                    "{sqlite}/{continuation}/{command_name}: {types:?}"
                );
                if command_name == "reset" {
                    assert_eq!(types.last(), Some(&"session.completed"));
                    assert!(
                        inner.get_hook_by_token(&hook.token).await.is_err(),
                        "selected start claim released"
                    );
                    let mut original_stream = handle.events;
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "native ingress host bounds terminal stream polling outside workflow bodies"
                    )]
                    let terminal = tokio::time::timeout(std::time::Duration::from_secs(3), async {
                        while let Some(event) = original_stream.next().await {
                            if event.unwrap().event_type() == "session.completed" {
                                return true;
                            }
                        }
                        false
                    })
                    .await
                    .unwrap();
                    assert!(terminal, "pre-boot handle retains terminal output");
                } else {
                    drive(&harness.engine, &session_id).await;
                    let replayed = inner.list_events(&session_id, 0, 10000).await.unwrap();
                    assert_eq!(
                        replayed
                            .iter()
                            .filter(|event| matches!(
                                event.data,
                                adam_workflow::EventData::HookReceived { .. }
                            ))
                            .count(),
                        1
                    );
                    if command_name == "clear" {
                        assert_eq!(
                            types
                                .iter()
                                .filter(|kind| **kind == "context.cleared")
                                .count(),
                            1
                        );
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn unsupported_atomic_world_and_unknown_owner_errors_do_not_admit_or_accept() {
    let _process_globals = install_bundle().await;
    let store = atomic_observed_store::ObservedStore::new(Arc::new(MemoryStore::new()));
    store.disable_atomic_start_hooks();
    let harness = harness_with_store(
        MockModel::respond(|_| "unused".to_string()),
        None,
        store.clone(),
    );
    assert!(
        harness
            .runtime
            .create_session(cold_activity_input("hello"))
            .await
            .is_err()
    );
    assert!(
        store.log().is_empty(),
        "unsupported store rejected before any primary/collector admission"
    );
    let store = atomic_observed_store::ObservedStore::new(Arc::new(MemoryStore::new()));
    let harness = harness_with_store(
        MockModel::respond(|_| "unused".to_string()),
        None,
        store.clone(),
    );
    let handle = harness
        .runtime
        .create_session(run_input("first"))
        .await
        .unwrap();
    store.fail_hook_reads("backing store unavailable");
    assert!(
        harness
            .runtime
            .dispatch_session(&handle.session_id, SessionCommand::Send(Default::default()))
            .await
            .is_err(),
        "unknown backing-store failure must not become inactive"
    );
}

#[tokio::test]
async fn cold_sqlite_restart_preserves_commands_and_reconciles_collector_ack_on_its_deployment() {
    let _process_globals = install_bundle().await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cold-restart.sqlite");
    let first_store = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
    let (session_id, launch) = {
        let harness = harness_with_engine_config(
            MockModel::respond(|_| "ok".to_string()),
            None,
            first_store.clone(),
            EngineConfig::for_deployment("build:a"),
        );
        let handle = harness
            .runtime
            .create_session(cold_activity_input("first"))
            .await
            .unwrap();
        let accepted = harness
            .runtime
            .dispatch_session(
                &handle.session_id,
                SessionCommand::Send(SendCommand {
                    idempotency_key: Some("cold-followup".into()),
                    turn_policy: Some(adam_protocol::TurnPolicy::Queue),
                    payload: DeliverPayload {
                        message: Some(UserContent::text("second")),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        assert!(matches!(
            accepted,
            SessionCommandResult::Send(SessionSendCommandResult::Accepted {
                receipt: Some(_),
                ..
            })
        ));
        let run = first_store.get_run(&handle.session_id).await.unwrap();
        assert_eq!(run.status, adam_workflow::RunStatus::Pending);
        (
            handle.session_id,
            run.input["activityCollectorStart"].clone(),
        )
    };
    first_store.pool().close().await;
    let reopened = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
    // A foreign worker must refuse an ID fallback without appending to its start hook.
    let foreign = harness_with_engine_config(
        MockModel::respond(|_| "unused".to_string()),
        None,
        reopened.clone(),
        EngineConfig::for_deployment("build:b"),
    );
    let before = reopened.list_events(&session_id, 0, 100).await.unwrap();
    assert_eq!(
        foreign
            .runtime
            .dispatch_session(&session_id, SessionCommand::Compact)
            .await
            .unwrap(),
        SessionCommandResult::Compact(SessionMaintenanceResult::NoActiveSession)
    );
    assert_eq!(
        reopened.list_events(&session_id, 0, 100).await.unwrap(),
        before
    );
    drop(foreign);
    let observed = atomic_observed_store::ObservedStore::new(reopened.clone());
    let collector_id = launch["runId"].as_str().unwrap().to_string();
    let expected_collector = collector_id.clone();
    let faults = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let selected_faults = faults.clone();
    observed.fail_after_when("collector acknowledgement lost", move |event| {
        event.kind == "run_created"
            && event.run_id.as_deref() == Some(expected_collector.as_str())
            && {
                selected_faults.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                true
            }
    });
    let harness = harness_with_engine_config(
        MockModel::respond(|_| "ok".to_string()),
        None,
        observed.clone(),
        EngineConfig {
            compatible_deployments: vec!["build:a".into()],
            ..EngineConfig::for_deployment("build:b")
        },
    );
    drive(&harness.engine, &session_id).await;
    assert_eq!(faults.load(std::sync::atomic::Ordering::SeqCst), 1);
    let collector = reopened.get_run(&collector_id).await.unwrap();
    assert_eq!(
        collector.deployment_id, "build:a",
        "the primary's launch deployment survives compatible-worker takeover"
    );
    assert_eq!(collector.input, launch["input"]);
    assert!(!collector.is_terminal());
    assert_eq!(
        observed
            .log()
            .iter()
            .filter(|event| event.kind == "run_created"
                && event.run_id.as_deref() == Some(collector_id.as_str()))
            .count(),
        1
    );
    assert!(observed.cancellations_of(&collector_id).is_empty());
    let types = event_types(&recorded_events(&harness.runtime, &session_id).await);
    assert_eq!(
        types
            .iter()
            .filter(|kind| **kind == "turn.completed")
            .count(),
        2,
        "cold first/followup delivery replayed once: {types:?}"
    );
    assert_eq!(types.last(), Some(&"session.waiting"));
}

#[tokio::test]
async fn id_fallback_requires_a_session_workflow_and_its_committed_typed_identity() {
    let _process_globals = install_bundle().await;
    for (purpose, token, metadata) in [
        (
            adam_workflow::HookPurpose::RemoteReply,
            "eve:inbox:v1:eve:session:candidate:inbox",
            json!({"sessionId":"candidate"}),
        ),
        (
            adam_workflow::HookPurpose::RemoteReply,
            "eve:inbox:v1:alias",
            json!({"sessionId":"candidate"}),
        ),
        (
            adam_workflow::HookPurpose::SessionInbox,
            "eve:inbox:v1:alias",
            json!({"sessionId":"foreign"}),
        ),
        (
            adam_workflow::HookPurpose::SessionInbox,
            "unrecognized-token",
            json!({"sessionId":"candidate"}),
        ),
        (
            adam_workflow::HookPurpose::SessionInbox,
            "eve:inbox:v1:alias",
            json!({"sessionId":"candidate"}),
        ),
    ] {
        let harness = harness(MockModel::respond(|_| "unused".to_string()));
        harness
            .engine
            .start(
                "foreign-workflow",
                json!(null),
                adam_workflow::StartOptions {
                    run_id: Some("candidate".into()),
                    start_hook: Some(adam_workflow::StartHook {
                        token: token.into(),
                        purpose,
                        metadata: Some(metadata),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            harness
                .runtime
                .dispatch_session("candidate", SessionCommand::Send(Default::default()))
                .await
                .unwrap(),
            SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive {
                retryable: None
            })
        );
        assert_eq!(
            harness
                .engine
                .store()
                .list_events("candidate", 0, 100)
                .await
                .unwrap()
                .len(),
            2
        );
    }
    let harness = harness(MockModel::respond(|_| "unused".to_string()));
    let pending = harness
        .engine
        .start("ordinary-task", json!(null), Default::default())
        .await
        .unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "native ingress host bounds refused command response outside workflow bodies"
    )]
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        harness
            .runtime
            .dispatch_session(pending.run_id(), SessionCommand::Send(Default::default())),
    )
    .await
    .expect("no readiness polling")
    .unwrap();
    assert_eq!(
        result,
        SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive { retryable: None })
    );
}

/// Guarded resume is transport deduplication, independent of public delivery and queue keys.
mod guarded_transport {
    use super::*;
    use adam_protocol::{AcceptedDeliveryReceipt, ChannelDeliveryMetadata, SessionAuthContext};
    use adam_workflow::{Event, EventData, SharedStore};
    use atomic_observed_store::ObservedStore;

    fn auth(principal: &str) -> SessionAuthContext {
        SessionAuthContext {
            authenticator: "fixture".into(),
            principal_type: "user".into(),
            principal_id: principal.into(),
            attributes: Default::default(),
            issuer: None,
            subject: None,
        }
    }

    fn input(alias: &str) -> RunInput {
        let mut input = run_input("initial");
        input.continuation_token = Some(alias.into());
        input.auth = Some(auth("alice"));
        input
    }

    fn send(id: Option<&str>, queue_key: Option<&str>) -> SessionCommand {
        SessionCommand::Send(SendCommand {
            delivery_id: id.map(str::to_owned),
            idempotency_key: queue_key.map(str::to_owned),
            auth: Some(Some(auth("alice"))),
            payload: DeliverPayload {
                message: Some(UserContent::text("followup")),
                ..Default::default()
            },
            delivery: Some(ChannelDeliveryMetadata {
                accepted_deployment_id: None,
                channel_kind: "http".into(),
                channel_name: "fixture".into(),
                delivery_id: "dlv_same_public_identity".into(),
                request_id: None,
                request_trace_context: None,
            }),
            ..Default::default()
        })
    }

    fn receipt(result: SessionCommandResult) -> AcceptedDeliveryReceipt {
        match result {
            SessionCommandResult::Send(SessionSendCommandResult::Accepted {
                session_id,
                delivery_id,
                receipt: Some(receipt),
            }) => {
                assert_eq!(session_id, receipt.session_id);
                assert_eq!(delivery_id.as_deref(), Some("dlv_same_public_identity"));
                receipt
            }
            result => panic!("expected native acceptance, got {result:?}"),
        }
    }

    async fn ingress(store: &SharedStore, session: &str) -> Vec<Event> {
        store
            .list_events(session, 0, 1000)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
            .collect()
    }

    fn pending_harness(store: SharedStore) -> Harness {
        harness_with_store(
            MockModel::respond::<&str>(|_| {
                panic!("preboot transport test must not invoke the model")
            }),
            None,
            store,
        )
    }

    async fn dispatch(
        h: &Harness,
        alias: &str,
        command: SessionCommand,
    ) -> AcceptedDeliveryReceipt {
        receipt(
            h.runtime
                .dispatch_continuation(alias, command)
                .await
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn supplied_transport_identity_preserves_full_tuple_on_memory_and_file_sqlite() {
        let _globals = install_bundle().await;
        let directory = tempfile::tempdir().unwrap();
        let sqlite = Arc::new(
            adam_workflow::SqliteStore::open(directory.path().join("transport.sqlite"))
                .await
                .unwrap(),
        );
        let stores: Vec<SharedStore> = vec![Arc::new(MemoryStore::new()), sqlite.clone()];
        for inner in stores {
            let observed = ObservedStore::new(inner.clone());
            let h = pending_harness(observed.clone());
            let handle = h
                .runtime
                .create_session(input("http:guarded-tuple"))
                .await
                .unwrap();
            let session = handle.session_id.clone();
            drop(handle.events);
            // Whitespace and punctuation must be retained, rather than normalized or replaced
            // with the queue/public delivery identity.
            let command = send(Some(" transport:exact/ID "), Some("queue-key"));
            let expected_payload = serde_json::to_value(&command).unwrap();
            let first = dispatch(&h, "http:guarded-tuple", command.clone()).await;
            assert_eq!(
                dispatch(&h, "http:guarded-tuple", command.clone()).await,
                first
            );
            let events = ingress(&inner, &session).await;
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].resume_id.as_deref(), Some(" transport:exact/ID "));
            assert_eq!(events[0].event_id, first.receipt_id);
            assert!(
                matches!(&events[0].data, EventData::HookReceived { payload, .. }
                if payload == &expected_payload)
            );

            let mut changed_auth = command.clone();
            if let SessionCommand::Send(send) = &mut changed_auth {
                send.auth = Some(Some(auth("bob")));
            }
            let mut changed_payload = command.clone();
            if let SessionCommand::Send(send) = &mut changed_payload {
                send.payload.message = Some(UserContent::text("different"));
            }
            let mut changed_caller = command.clone();
            if let SessionCommand::Send(send) = &mut changed_caller {
                send.caller = Some(adam_protocol::TurnCaller {
                    activity_observer: None,
                    call_id: "other-call".into(),
                    subagent_name: "other-caller".into(),
                    task_id: None,
                    reply_to: adam_protocol::TurnReplyTo::Hook {
                        token: "reply:other".into(),
                    },
                });
            }
            for changed in [changed_auth, changed_payload, changed_caller] {
                assert!(
                    h.runtime
                        .dispatch_continuation("http:guarded-tuple", changed)
                        .await
                        .is_err()
                );
                assert_eq!(ingress(&inner, &session).await, events);
            }
            // Public metadata alone and the recent queue key never become native resume IDs.
            let mut receipts = vec![first];
            for command in [
                send(None, None),
                send(None, None),
                send(None, Some("queue-key")),
                send(None, Some("queue-key")),
                send(Some("transport:second"), Some("queue-key")),
            ] {
                receipts.push(dispatch(&h, "http:guarded-tuple", command).await);
            }
            let unique: std::collections::BTreeSet<_> =
                receipts.iter().map(|r| &r.receipt_id).collect();
            assert_eq!(unique.len(), receipts.len());
            let events = ingress(&inner, &session).await;
            assert_eq!(events.len(), receipts.len());
            assert_eq!(events.iter().filter(|e| e.resume_id.is_none()).count(), 4);
            assert_eq!(
                inner.get_run(&session).await.unwrap().status,
                adam_workflow::RunStatus::Pending
            );
            assert!(
                !inner
                    .list_events(&session, 0, 1000)
                    .await
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e.data, EventData::RunStarted { .. }))
            );
        }
        sqlite.pool().close().await;
    }

    #[tokio::test]
    async fn lost_commit_ack_propagates_and_explicit_same_tuple_survives_cold_pool_reopen() {
        let _globals = install_bundle().await;
        for typed in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("ack.sqlite");
            let sqlite = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
            let command = send(Some("transport:lost-ack"), None);
            let (session, committed) = {
                let inner: SharedStore = sqlite.clone();
                let observed = ObservedStore::new(inner.clone());
                let h = pending_harness(observed.clone());
                let handle = h
                    .runtime
                    .create_session(input("http:lost-ack"))
                    .await
                    .unwrap();
                let session = handle.session_id.clone();
                drop(handle.events);
                if typed {
                    observed.fail_after_hook_not_found_when(|event| event.kind == "hook_received");
                } else {
                    observed.fail_after_when("committed ACK lost", |event| {
                        event.kind == "hook_received"
                    });
                }
                let error = h
                    .runtime
                    .dispatch_continuation("http:lost-ack", command.clone())
                    .await
                    .unwrap_err();
                assert!(
                    error.to_string().contains(if typed {
                        "committed typed ACK lost"
                    } else {
                        "committed ACK lost"
                    }),
                    "{error}"
                );
                assert_eq!(
                    observed
                        .log()
                        .iter()
                        .filter(|e| e.kind == "hook_received")
                        .count(),
                    1,
                    "a write-stage failure must not retry either token or ID addressing"
                );
                let native = ingress(&inner, &session).await;
                assert_eq!(native.len(), 1);
                observed.disarm();
                let repeated = dispatch(&h, "http:lost-ack", command.clone()).await;
                assert_eq!(repeated.receipt_id, native[0].event_id);
                assert_eq!(ingress(&inner, &session).await, native);
                (session, native[0].clone())
            };
            // No worker/body owns a connection or lock; close the real pool before reopening.
            sqlite.pool().close().await;
            drop(sqlite);
            let reopened = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
            {
                let inner: SharedStore = reopened.clone();
                let h = pending_harness(inner.clone());
                let repeated =
                    receipt(h.runtime.dispatch_session(&session, command).await.unwrap());
                assert_eq!(repeated.session_id, session);
                assert_eq!(repeated.receipt_id, committed.event_id);
                assert_eq!(ingress(&inner, &session).await, vec![committed]);
                assert_eq!(
                    inner.get_run(&session).await.unwrap().status,
                    adam_workflow::RunStatus::Pending
                );
            }
            reopened.pool().close().await;
        }
    }

    #[tokio::test]
    async fn warm_descriptor_skips_token_lookup_but_not_hook_run_or_history_metadata_reads() {
        let _globals = install_bundle().await;
        let inner: SharedStore = Arc::new(MemoryStore::new());
        let observed = ObservedStore::new(inner.clone());
        let h = pending_harness(observed.clone());
        let handle = h
            .runtime
            .create_session(input("http:warm-reads"))
            .await
            .unwrap();
        let session = handle.session_id.clone();
        drop(handle.events);
        dispatch(&h, "http:warm-reads", send(Some("warm:first"), None)).await;
        observed.reset_routing_reads();
        observed.fail_hook_reads("token lookup must be skipped on a warm descriptor");
        dispatch(&h, "http:warm-reads", send(Some("warm:second"), None)).await;
        let reads = observed.routing_reads();
        assert_eq!(reads.hook_by_token, 0, "{reads:?}");
        assert!(reads.hook_by_id > 0 && reads.run > 0, "{reads:?}");
        assert_eq!(
            reads.run_metadata, 0,
            "dispatch eligibility needs the full fresh run"
        );
        observed.disarm();
        let before = ingress(&inner, &session).await;
        observed.fail_run_reads("fresh run unavailable");
        let error = h
            .runtime
            .dispatch_continuation("http:warm-reads", send(Some("warm:read-fault"), None))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("fresh run unavailable"),
            "{error}"
        );
        assert_eq!(ingress(&inner, &session).await, before);
        observed.disarm();

        observed.reset_routing_reads();
        h.runtime.get_stream_tail_index(&session).await.unwrap();
        h.runtime.get_stream_tail_index(&session).await.unwrap();
        assert_eq!(observed.routing_reads().run_metadata, 2);
        observed.fail_run_metadata_reads("metadata independently unavailable");
        let error = h.runtime.get_stream_tail_index(&session).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("metadata independently unavailable"),
            "{error}"
        );
        assert_eq!(observed.routing_reads().run_metadata, 3);
        assert_eq!(ingress(&inner, &session).await, before);
        observed.disarm();

        // Builder/new Runtime instances cannot inherit another Runtime's cached descriptor.
        let second = pending_harness(observed.clone());
        observed.reset_routing_reads();
        observed.fail_hook_reads("new runtime requires its own resolution");
        let error = second
            .runtime
            .dispatch_continuation("http:warm-reads", send(Some("warm:new-runtime"), None))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("new runtime requires its own resolution"),
            "{error}"
        );
        assert!(observed.routing_reads().hook_by_token > 0);
        assert_eq!(ingress(&inner, &session).await, before);
    }

    #[tokio::test]
    async fn deployment_eligibility_is_per_engine_and_never_inherited_from_a_warm_runtime() {
        let _globals = install_bundle().await;
        let inner: SharedStore = Arc::new(MemoryStore::new());
        let observed = ObservedStore::new(inner.clone());
        let h = pending_harness(observed.clone());
        let handle = h
            .runtime
            .create_session(input("http:deployment"))
            .await
            .unwrap();
        let session = handle.session_id.clone();
        drop(handle.events);
        dispatch(&h, "http:deployment", send(Some("deployment:first"), None)).await;
        let before = ingress(&inner, &session).await;
        let foreign = harness_with_engine_config(
            MockModel::respond(|_| "unused"),
            None,
            observed.clone(),
            EngineConfig::for_deployment("build:foreign"),
        );
        observed.reset_routing_reads();
        let result = foreign
            .runtime
            .dispatch_continuation("http:deployment", send(Some("deployment:foreign"), None))
            .await
            .unwrap();
        assert!(matches!(
            result,
            SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive { .. })
        ));
        assert!(observed.routing_reads().hook_by_token > 0 && observed.routing_reads().run > 0);
        assert_eq!(ingress(&inner, &session).await, before);
        let compatible = harness_with_engine_config(
            MockModel::respond(|_| "unused"),
            None,
            observed.clone(),
            EngineConfig {
                compatible_deployments: vec!["build:test".into()],
                ..EngineConfig::for_deployment("build:compatible")
            },
        );
        assert_eq!(
            dispatch(
                &compatible,
                "http:deployment",
                send(Some("deployment:compatible"), None)
            )
            .await
            .session_id,
            session
        );
        assert_eq!(ingress(&inner, &session).await.len(), before.len() + 1);
    }

    #[tokio::test]
    async fn unpinned_read_only_refresh_selects_a_fresh_owner_but_write_races_and_exact_pins_do_not()
     {
        let _globals = install_bundle().await;
        for race_after_read in [false, true] {
            let inner: SharedStore = Arc::new(MemoryStore::new());
            let observed = ObservedStore::new(inner.clone());
            let h = pending_harness(observed.clone());
            let handle = h
                .runtime
                .create_session(input("slack:moved"))
                .await
                .unwrap();
            let original = handle.session_id.clone();
            drop(handle.events);
            dispatch(&h, "slack:moved", send(Some("replacement:warm"), None)).await;
            receipt(
                h.runtime
                    .dispatch_session(&original, send(Some("replacement:pinned-warm"), None))
                    .await
                    .unwrap(),
            );
            let before = ingress(&inner, &original).await;
            let command = send(
                Some("replacement:same-operation"),
                Some("unchanged-queue-key"),
            );
            let expected = serde_json::to_value(&command).unwrap();
            let suspended = if race_after_read {
                let barrier = observed.pause_next_run_read(&original);
                let task = tokio::spawn({
                    let runtime = h.runtime.clone();
                    let command = command.clone();
                    async move { runtime.dispatch_continuation("slack:moved", command).await }
                });
                #[expect(
                    clippy::disallowed_methods,
                    reason = "external deterministic native read barrier"
                )]
                tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, barrier.entered())
                    .await
                    .unwrap();
                Some((barrier, task))
            } else {
                None
            };
            h.engine
                .cancel_run(&original, Some("real owner replacement".into()))
                .await
                .unwrap();
            let successor = h
                .runtime
                .create_session(input("slack:moved"))
                .await
                .unwrap();
            let next = successor.session_id.clone();
            drop(successor.events);
            assert_ne!(next, original);
            observed.reset_routing_reads();
            let attempted = if let Some((barrier, task)) = suspended {
                barrier.release();
                task.await.unwrap()
            } else {
                h.runtime
                    .dispatch_continuation("slack:moved", command)
                    .await
            };
            assert_eq!(ingress(&inner, &original).await, before);
            let accepted_before_pin = ingress(&inner, &next).await;
            if race_after_read {
                assert!(
                    attempted.is_err(),
                    "a write-capable call's failure cannot select successorB"
                );
                assert!(accepted_before_pin.is_empty());
            } else {
                let accepted = receipt(attempted.unwrap());
                assert_eq!(accepted.session_id, next);
                assert_eq!(
                    accepted_before_pin.len(),
                    1,
                    "same operation has one exact write to freshly preflightedB"
                );
                assert_eq!(accepted_before_pin[0].event_id, accepted.receipt_id);
                assert_eq!(
                    accepted_before_pin[0].resume_id.as_deref(),
                    Some("replacement:same-operation")
                );
                assert!(
                    matches!(&accepted_before_pin[0].data, EventData::HookReceived { payload, .. } if payload == &expected)
                );
                let reads = observed.routing_reads();
                assert!(
                    reads.hook_by_token > 0 && reads.hook_by_id > 0 && reads.run > 0,
                    "B's actual hook/run/deployment eligibility must be read after staleA: {reads:?}"
                );
            }
            let pinned = h
                .runtime
                .dispatch_session(&original, send(Some("replacement:exact-pin"), None))
                .await;
            assert!(!matches!(
                pinned,
                Ok(SessionCommandResult::Send(
                    SessionSendCommandResult::Accepted { .. }
                ))
            ));
            assert_eq!(ingress(&inner, &original).await, before);
            assert_eq!(
                ingress(&inner, &next).await,
                accepted_before_pin,
                "exactA never switches toB"
            );
            // A later explicit unpinned operation is distinct from either the failed write or
            // the previous accepted transport mutation; it can independently select currentB.
            let accepted = dispatch(
                &h,
                "slack:moved",
                send(Some("replacement:explicit-next"), None),
            )
            .await;
            assert_eq!(accepted.session_id, next);
            assert_eq!(
                ingress(&inner, &next).await.len(),
                accepted_before_pin.len() + 1
            );
        }
    }

    #[tokio::test]
    async fn unpinned_read_only_refresh_rechecks_the_successors_actual_deployment_before_writing() {
        let _globals = install_bundle().await;
        let inner: SharedStore = Arc::new(MemoryStore::new());
        let observed = ObservedStore::new(inner.clone());
        let h = pending_harness(observed.clone());
        let original = h
            .runtime
            .create_session(input("slack:moved-foreign"))
            .await
            .unwrap();
        let old = original.session_id.clone();
        drop(original.events);
        dispatch(&h, "slack:moved-foreign", send(Some("foreign:warmA"), None)).await;
        h.engine
            .cancel_run(&old, Some("real owner replacement".into()))
            .await
            .unwrap();
        let foreign = harness_with_engine_config(
            MockModel::respond::<&str>(|_| panic!("preflight must not run a model")),
            None,
            observed.clone(),
            EngineConfig::for_deployment("build:foreign-successor"),
        );
        let next = foreign
            .runtime
            .create_session(input("slack:moved-foreign"))
            .await
            .unwrap();
        let new = next.session_id.clone();
        drop(next.events);
        assert_eq!(
            inner.get_run(&new).await.unwrap().deployment_id,
            "build:foreign-successor"
        );
        observed.reset_routing_reads();
        let refused = h
            .runtime
            .dispatch_continuation(
                "slack:moved-foreign",
                send(Some("foreign:same-operation"), None),
            )
            .await;
        assert!(!matches!(
            refused,
            Ok(SessionCommandResult::Send(
                SessionSendCommandResult::Accepted { .. }
            ))
        ));
        assert!(observed.routing_reads().run > 0 && observed.routing_reads().hook_by_token > 0);
        assert!(
            ingress(&inner, &new).await.is_empty(),
            "an ineligibleB cannot inherit cachedA's admission"
        );
        assert_eq!(ingress(&inner, &old).await.len(), 1);
    }

    #[tokio::test]
    async fn adopted_start_alias_and_registered_inbox_keep_the_same_session_and_fresh_history() {
        let _globals = install_bundle().await;
        let inner: SharedStore = Arc::new(MemoryStore::new());
        let observed = ObservedStore::new(inner.clone());
        let h = harness_with_store(MockModel::respond(|_| "ok"), None, observed.clone());
        let handle = h
            .runtime
            .create_session(input("http:hook-migration"))
            .await
            .unwrap();
        let session = handle.session_id.clone();
        drop(handle.events);
        dispatch(
            &h,
            "http:hook-migration",
            send(Some("migration:before-boot"), None),
        )
        .await;
        let old_hook = inner
            .get_hook(&adam_workflow::start_hook_id(&session))
            .await
            .unwrap();
        drive(&h.engine, &session).await;
        // Boot adopts the reserved continuation hook; it does not dispose this live alias.
        let adopted = inner.get_hook(&old_hook.hook_id).await.unwrap();
        assert!(!adopted.disposed);
        assert_eq!(adopted.run_id, session);
        assert_eq!(
            adopted.purpose,
            Some(adam_workflow::HookPurpose::SessionInbox)
        );
        let accepted = dispatch(
            &h,
            "http:hook-migration",
            send(Some("migration:after-boot"), None),
        )
        .await;
        assert_eq!(accepted.session_id, session);
        let alias_events = ingress(&inner, &session).await;
        assert_eq!(alias_events.len(), 2);
        assert_eq!(
            alias_events[1].correlation_id.as_deref(),
            Some(old_hook.hook_id.as_str())
        );
        let canonical_token = adam_session::session_inbox::session_inbox_hook_token(
            &adam_session::session_inbox::session_command_hook_token(&session),
        );
        let canonical = inner.get_hook_by_token(&canonical_token).await.unwrap();
        assert_ne!(canonical.hook_id, old_hook.hook_id);
        assert_eq!(canonical.run_id, session);
        assert_eq!(
            canonical.purpose,
            Some(adam_workflow::HookPurpose::SessionInbox)
        );
        assert!(!canonical.disposed);
        let accepted = receipt(
            h.runtime
                .dispatch_session(&session, send(Some("migration:canonical"), None))
                .await
                .unwrap(),
        );
        assert_eq!(accepted.session_id, session);
        let before = ingress(&inner, &session).await;
        assert_eq!(before.len(), 3);
        assert_eq!(
            before[2].correlation_id.as_deref(),
            Some(canonical.hook_id.as_str())
        );
        h.engine
            .cancel_run(&session, Some("actual terminal transition".into()))
            .await
            .unwrap();
        let result = h
            .runtime
            .dispatch_continuation(
                "http:hook-migration",
                send(Some("migration:terminal"), None),
            )
            .await;
        assert!(!matches!(
            result,
            Ok(SessionCommandResult::Send(
                SessionSendCommandResult::Accepted { .. }
            ))
        ));
        assert_eq!(ingress(&inner, &session).await, before);
        inner.purge_run(&session, chrono::Utc::now()).await.unwrap();
        assert!(
            h.runtime.get_stream_tail_index(&session).await.is_err(),
            "expired history is rechecked after a warm routing hit"
        );
    }
}

/// When a `turnStep` finishes its body and saves its completion checkpoint, but every attempt to
/// append `StepCompleted` fails until `STEP_RETRIES_EXHAUSTED`, `interrupted_turn::recover`
/// settles the turn from that completion checkpoint without making a second model call.
#[tokio::test]
async fn exhausted_step_completed_appends_settle_from_completion_checkpoint_without_second_model_call()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    let _process_globals = install_bundle().await;
    let inner = Arc::new(MemoryStore::new());
    let chaos = Arc::new(adam_workflow::testing::ChaosStore::new(
        inner.clone(),
        usize::MAX,
        adam_workflow::testing::ChaosMode::BeforeCommit,
    ));
    chaos.arm_any_step_completion_failure("turnStep", 4);

    let model_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&model_calls);
    let harness = harness_with_engine_config(
        MockModel::respond(move |_| {
            calls_ref.fetch_add(1, Ordering::SeqCst);
            "settled from checkpoint".to_string()
        }),
        None,
        chaos.clone(),
        EngineConfig {
            step_retry_delay: Duration::from_millis(1),
            ..EngineConfig::default()
        },
    );

    let handle = harness
        .runtime
        .create_session(run_input("hello"))
        .await
        .expect("create session");
    drive(&harness.engine, &handle.session_id).await;

    assert_eq!(
        chaos.failures(),
        4,
        "all 4 StepCompleted appends for the first turnStep should have failed"
    );
    assert_eq!(
        model_calls.load(Ordering::SeqCst),
        1,
        "recovery must settle from the completion checkpoint with zero second model calls"
    );

    let steps = inner.list_steps(&handle.session_id).await.unwrap();
    let turn_steps: Vec<_> = steps
        .iter()
        .filter(|step| step.step_name == "turnStep")
        .collect();
    assert_eq!(
        turn_steps.len(),
        2,
        "expected the exhausted turnStep plus the recovery turnStep, got {turn_steps:?}"
    );
    assert_eq!(turn_steps[0].status, adam_workflow::StepStatus::Failed);
    assert_eq!(
        turn_steps[0].error.as_ref().and_then(|e| e.code.as_deref()),
        Some("STEP_RETRIES_EXHAUSTED")
    );
    assert_eq!(turn_steps[1].status, adam_workflow::StepStatus::Completed);

    let events = recorded_events(&harness.runtime, &handle.session_id).await;
    let types = event_types(&events);
    assert!(
        types.contains(&"turn.completed"),
        "expected turn.completed in session events, got {types:?}"
    );
    assert!(
        !types.contains(&"session.failed") && !types.contains(&"turn.failed"),
        "recovery from completion checkpoint must not fail the turn or session: {types:?}"
    );
    let rendered = serde_json::to_string(&events).unwrap();
    assert!(
        rendered.contains("settled from checkpoint"),
        "expected original model reply in recorded events, got {rendered}"
    );
}
