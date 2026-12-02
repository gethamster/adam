//! Invocation cancellation enters the native inbox with its original caller.
#![allow(clippy::disallowed_methods)]

mod support;

use std::sync::Arc;

use adam_channel::BoxError;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::http_adapter::http_adapter;
use adam_channel::invocation::{
    InvocationReadable, InvocationRun, InvocationRunError, InvocationRunStatus, InvocationRuns,
    WorkflowAgentInvocationExecution, WorkflowAgentInvocationExecutionInput,
    prepare_invocation_metadata,
};
use adam_channel::route_context::{RouteSessionCreator, RouteSessionInput};
use adam_channel::runtime::{RunInputMessage, Runtime};
use adam_protocol::{RunMode, SessionAuthContext, UserContent};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, EventData, MemoryStore, WorkflowRegistry, WorldStore};
use async_trait::async_trait;
use futures::StreamExt;
use serde_json::Value;

// These runs have not executed: only their actual native creation and inbox admission are
// exercised. No event-history projection, model call, or control settlement is synthesized.
struct PendingRuns(Arc<Engine>);

#[async_trait]
impl InvocationRuns for PendingRuns {
    async fn get(&self, id: &str) -> Result<InvocationRun, InvocationRunError> {
        let run = self
            .0
            .store()
            .get_run(id)
            .await
            .map_err(|error| InvocationRunError::Other(Box::new(error)))?;
        Ok(InvocationRun {
            run_id: run.run_id,
            status: match run.status {
                adam_workflow::RunStatus::Pending => InvocationRunStatus::Pending,
                adam_workflow::RunStatus::Running => InvocationRunStatus::Running,
                adam_workflow::RunStatus::Cancelled => InvocationRunStatus::Cancelled,
                other => panic!("unexpected fixture run status: {other:?}"),
            },
            attributes: run.attributes,
            created_at: run.created_at,
            expired_at: run.expired_at,
        })
    }

    async fn readable(&self, id: &str, _: i64) -> Result<InvocationReadable, BoxError> {
        let tail = self
            .0
            .store()
            .stream_info(id, &adam_workflow::stream_name(None))
            .await?;
        assert_eq!(tail.tail_index, -1, "fixture never executes the workflow");
        Ok(InvocationReadable {
            tail_index: -1,
            chunks: futures::stream::empty().boxed(),
        })
    }

    async fn return_value(&self, _: &str) -> Result<Value, BoxError> {
        panic!("a pending fixture has no completed output")
    }

    async fn cancel(&self, id: &str) -> Result<(), InvocationRunError> {
        self.0
            .cancel_run(id, None)
            .await
            .map_err(|error| InvocationRunError::Other(Box::new(error)))
    }
}

fn caller(id: &str) -> SessionAuthContext {
    SessionAuthContext {
        authenticator: "oidc".into(),
        issuer: Some("https://identity.example".into()),
        principal_type: "user".into(),
        principal_id: id.into(),
        subject: Some(id.into()),
        attributes: Default::default(),
    }
}

async fn cancel_pending_invocation(auth: Option<SessionAuthContext>) {
    support::bundle::install_bundle().await;
    let store = Arc::new(MemoryStore::new());
    let registry = WorkflowRegistry::new();
    registry.register_fn(
        adam_protocol::stable_workflow_names::workflow_entry_workflow_id(),
        |_, _| Box::pin(std::future::pending()),
    );
    let engine = Engine::new(
        store.clone(),
        registry,
        EngineConfig::for_deployment("test"),
    );
    let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    let metadata =
        prepare_invocation_metadata(auth.as_ref(), &UserContent::text("work"), None, None).unwrap();
    let input = RouteSessionInput {
        auth: auth.clone(),
        continuation_token: Some(metadata.continuation_token.clone()),
        external_invocation: Some(metadata),
        mode: RunMode::Task,
        input: RunInputMessage {
            message: Some(UserContent::text("work")),
            ..Default::default()
        },
        ..Default::default()
    }
    .into_run_input(http_adapter(), Some("mcp".into()), None);
    let id = runtime.create_session(input).await.unwrap().session_id;
    let operations = create_channel_operations(ChannelAddressInput {
        adapter: http_adapter(),
        channel_name: "mcp".into(),
        runtime,
        metadata: None,
        turn_policy: None,
        task_delivery_policy: None,
    });
    let execution = WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
        create_session: Arc::new(RouteSessionCreator::new(|_| async {
            Err("no replacement allowed".into())
        })),
        from: operations.from,
        runs: Arc::new(PendingRuns(engine.clone())),
    });
    let before = store.list_events(&id, 0, 100).await.unwrap();
    let other = caller("bob");
    assert!(execution.cancel(Some(&other), &id).await.unwrap().is_none());
    assert_eq!(
        store.list_events(&id, 0, 100).await.unwrap().len(),
        before.len()
    );

    let current = execution.cancel(auth.as_ref(), &id).await.unwrap().unwrap();
    assert_eq!(
        current.status(),
        adam_channel::invocation::AgentInvocationStatus::Working
    );
    assert_eq!(
        store.get_run(&id).await.unwrap().status,
        adam_workflow::RunStatus::Pending
    );
    let events = store.list_events(&id, 0, 100).await.unwrap();
    let received: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.data {
            EventData::HookReceived { payload, .. } => Some(payload),
            _ => None,
        })
        .collect();
    assert_eq!(received.len(), 1, "one native control admission");
    assert_eq!(received[0]["kind"], "cancel");
    assert_eq!(received[0]["auth"], serde_json::to_value(auth).unwrap());
    assert!(
        received[0].get("turnId").is_none(),
        "current-turn selection remains native"
    );
    // Cancelling an invocation also cancels the background tasks its session owns.
    assert_eq!(received[0]["tasks"], true);
    assert!(
        events
            .iter()
            .all(|event| event.event_type() != adam_workflow::EventType::RunCancelled)
    );
    assert_eq!(
        store
            .list_runs(Default::default())
            .await
            .unwrap()
            .data
            .len(),
        1
    );
}

#[tokio::test]
async fn invocation_cancel_admits_the_original_caller_without_ending_the_workflow() {
    cancel_pending_invocation(Some(caller("alice"))).await;
}

#[tokio::test]
async fn anonymous_invocation_cancel_does_not_acquire_the_session_principal() {
    cancel_pending_invocation(None).await;
}
