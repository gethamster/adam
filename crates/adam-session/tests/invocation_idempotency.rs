//! Durable agent submission identity is enforced by the workflow store, not a process cache.
#![allow(clippy::disallowed_methods)]

mod support;

use std::sync::Arc;

use adam_channel::http_adapter::http_adapter;
use adam_channel::invocation::prepare_invocation_metadata;
use adam_channel::route_context::RouteSessionInput;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_protocol::{RunMode, SessionAuthContext, UserContent};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, SqliteStore, WorkflowRegistry, WorldStore};
use serde_json::json;
use support::bundle::install_bundle;

fn input(principal: &str, channel: &str, message: &str, key: Option<&str>) -> RunInput {
    let auth = SessionAuthContext {
        authenticator: "oidc".into(),
        issuer: Some("https://identity.example".into()),
        principal_id: principal.into(),
        principal_type: "user".into(),
        subject: Some(principal.into()),
        attributes: Default::default(),
    };
    let message = UserContent::text(message);
    let metadata = prepare_invocation_metadata(Some(&auth), &message, None, key).unwrap();
    RouteSessionInput {
        auth: Some(auth),
        continuation_token: Some(metadata.continuation_token.clone()),
        external_invocation: Some(metadata),
        mode: RunMode::Task,
        input: RunInputMessage {
            message: Some(message),
            ..Default::default()
        },
        ..Default::default()
    }
    .into_run_input(http_adapter(), Some(channel.into()), None)
}

fn runtime(store: adam_workflow::store::SharedStore) -> Arc<SessionRuntime> {
    let engine = Engine::new(
        store,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("test"),
    );
    SessionRuntime::new(engine, SessionRuntimeConfig::default())
}

async fn assert_atomic_starts(store: &MemoryStore, expected_runs: usize) {
    let runs = store.list_runs(Default::default()).await.unwrap().data;
    assert_eq!(runs.len(), expected_runs);
    for run in runs {
        let events = store.list_events(&run.run_id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .iter()
                .map(|event| event.event_type())
                .collect::<Vec<_>>(),
            vec![
                adam_workflow::EventType::RunCreated,
                adam_workflow::EventType::HookCreated
            ]
        );
        assert_eq!(
            events.iter().map(|event| event.slot).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert!(events.iter().all(|event| event.run_id == run.run_id));
        let hooks = store.list_hooks(&run.run_id).await.unwrap();
        assert_eq!(hooks.len(), 1);
        let hook = &hooks[0];
        assert_eq!(hook.hook_id, adam_workflow::start_hook_id(&run.run_id));
        assert_eq!(
            events[1].correlation_id.as_deref(),
            Some(hook.hook_id.as_str())
        );
        assert_eq!(hook.run_id, run.run_id);
        assert_eq!(hook.purpose, Some(adam_workflow::HookPurpose::SessionInbox));
        assert!(hook.is_system && !hook.is_webhook && !hook.disposed);
        let continuation = run.input["serializedContext"]["eve.continuationToken"]
            .as_str()
            .unwrap();
        assert!(!continuation.is_empty());
        assert_eq!(
            hook.token,
            adam_session::session_inbox::session_inbox_hook_token(continuation)
        );
        assert_eq!(hook.metadata, Some(json!({"sessionId": run.run_id})));
    }
}

#[tokio::test]
async fn concurrent_starts_commit_one_run_and_recover_the_same_handle() {
    install_bundle().await;
    let store = Arc::new(MemoryStore::new());
    let first = runtime(store.clone());
    let second = runtime(store.clone());
    let request = input("alice", "mcp", "build", Some("delivery-1"));
    let (a, b) = tokio::join!(
        first.create_session(request.clone()),
        second.create_session(request)
    );
    assert_eq!(a.unwrap().session_id, b.unwrap().session_id);
    assert_atomic_starts(&store, 1).await;
}

#[tokio::test]
async fn changed_arguments_conflict_without_creating_another_run() {
    install_bundle().await;
    let store = Arc::new(MemoryStore::new());
    let runtime = runtime(store.clone());
    runtime
        .create_session(input("alice", "mcp", "build", Some("delivery-1")))
        .await
        .unwrap();
    let error = runtime
        .create_session(input("alice", "mcp", "delete", Some("delivery-1")))
        .await
        .expect_err("changed message must conflict");
    assert!(error.to_string().contains("different arguments"), "{error}");
    assert!(
        error
            .downcast_ref::<adam_channel::invocation::InvocationStartError>()
            .is_some(),
        "MCP must receive a typed conflict rather than a sanitized internal error"
    );
    assert_atomic_starts(&store, 1).await;
}

#[tokio::test]
async fn keys_are_scoped_to_principal_and_channel_and_unkeyed_calls_remain_distinct() {
    install_bundle().await;
    let store = Arc::new(MemoryStore::new());
    let runtime = runtime(store.clone());
    let mut ids = std::collections::BTreeSet::new();
    for (principal, channel, key) in [
        ("alice", "mcp", Some("delivery-1")),
        ("bob", "mcp", Some("delivery-1")),
        ("alice", "other", Some("delivery-1")),
        ("alice", "mcp", None),
        ("alice", "mcp", None),
    ] {
        ids.insert(
            runtime
                .create_session(input(principal, channel, "build", key))
                .await
                .unwrap()
                .session_id,
        );
    }
    assert_eq!(ids.len(), 5);
    assert_atomic_starts(&store, 5).await;
}

#[tokio::test]
async fn sqlite_reopen_recovers_a_lost_response_including_a_completed_run() {
    install_bundle().await;
    // This case verifies retained completed-result replay, separately from expired tombstones.
    // A scoped authored override leaves the other privacy-default fixture cases unchanged.
    let mut artifacts = adam_runtime::runtime_session::read_bundled_compiled_artifacts().unwrap();
    Arc::make_mut(&mut artifacts.manifest)
        .node
        .config
        .experimental = Some(
        adam_compiler::manifest::CompiledAgentExperimentalDefinition {
            workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                ..Default::default()
            }),
        },
    );
    adam_runtime::runtime_session::with_bundled_compiled_artifacts(
        artifacts,
        Some("retained-submission-replay"),
        async {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("world.sqlite");
            let request = input("alice", "mcp", "build", Some("delivery-1"));
            let id = {
                let store = Arc::new(SqliteStore::open(&path).await.unwrap());
                let engine = Engine::new(
                    store.clone(),
                    WorkflowRegistry::new(),
                    EngineConfig::for_deployment("first"),
                );
                engine.registry().register_fn(
                    adam_protocol::stable_workflow_names::workflow_entry_workflow_id(),
                    |ctx, input| Box::pin(async move {
                        use adam_session::session::finalization::{
                            SessionFinalizationContext, SessionTerminalOutcome, finalize_session,
                        };
                        let input: adam_session::session::entry_input::WorkflowEntryInput =
                            serde_json::from_value(input).unwrap();
                        let mut context = input.serialized_context;
                        let id = ctx.run_id();
                        context.insert("eve.sessionId".into(), json!(id));
                        context.insert("eve.sessionInbox".into(), json!({"sessionId":id}));
                        let inbox = adam_session::session_inbox::SessionInbox::new(ctx.clone(), &id);
                        inbox.claim_session_hook(&adam_protocol::inbox::session_command_hook_token(&id))
                            .await.map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                        // This fixture tests a retained completed handle. End it through the
                        // actual no-turn finalizer so native terminal evidence is verified.
                        let result = finalize_session(
                            &SessionTerminalOutcome::Expired,
                            SessionFinalizationContext {
                                ctx: &ctx, caller: None, serialized_context: &context,
                                session_state: None, mode: RunMode::Task,
                                session_writable: &ctx.writable(None),
                                children: &adam_session::child_session_runtime::RootOnlyChildSessionRuntime,
                                children_terminated: true,
                            },
                        ).await.map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                        inbox.dispose();
                        Ok(serde_json::to_value(result).unwrap())
                    }),
                );
                let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
                let id = runtime
                    .create_session(request.clone())
                    .await
                    .unwrap()
                    .session_id;
                engine.drive(&id).await.unwrap();
                store.pool().close().await;
                id
            };
            let store = Arc::new(SqliteStore::open(&path).await.unwrap());
            let replay = runtime(store.clone())
                .create_session(request)
                .await
                .unwrap();
            assert_eq!(replay.session_id, id);
            use adam_workflow::store::WorldStore;
            assert_eq!(
                store.get_run(&id).await.unwrap().status,
                adam_workflow::RunStatus::Completed
            );
            store.pool().close().await;
        },
    )
    .await;
}

#[tokio::test]
async fn expired_submission_remains_a_tombstone_and_never_restarts() {
    use adam_workflow::store::WorldStore;
    install_bundle().await;
    let store = Arc::new(MemoryStore::new());
    let runtime = runtime(store.clone());
    let request = input("alice", "mcp", "build", Some("delivery-1"));
    let id = runtime
        .create_session(request.clone())
        .await
        .unwrap()
        .session_id;
    store.purge_run(&id, chrono::Utc::now()).await.unwrap();
    let error = runtime
        .create_session(request)
        .await
        .expect_err("expired key must fail");
    assert!(error.to_string().contains("expired invocation"), "{error}");
    assert_eq!(store.event_count(), 0, "no replacement run was created");
}

#[tokio::test]
async fn sqlite_connections_arbitrate_concurrent_submissions_with_changed_arguments() {
    use adam_workflow::store::WorldStore;
    install_bundle().await;
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("world.sqlite");
    let store_a = Arc::new(SqliteStore::open(&path).await.unwrap());
    let store_b = Arc::new(SqliteStore::open(&path).await.unwrap());
    let first = runtime(store_a.clone());
    let second = runtime(store_b.clone());
    let (a, b) = tokio::join!(
        first.create_session(input("alice", "mcp", "build", Some("key"))),
        second.create_session(input("alice", "mcp", "different", Some("key")))
    );
    assert_ne!(a.is_ok(), b.is_ok(), "exactly one conflicting request wins");
    let error = a.err().or_else(|| b.err()).unwrap();
    assert!(error.to_string().contains("different arguments"), "{error}");
    assert_eq!(
        store_a
            .list_runs(adam_workflow::store::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap()
            .data
            .len(),
        1
    );
    store_a.pool().close().await;
    store_b.pool().close().await;
}
