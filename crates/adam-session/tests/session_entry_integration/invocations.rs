//! Real invocation turns use the existing session entry and model harness.
use super::*;
use adam_channel::BoxError;
use adam_channel::channel_address::{ChannelAddressDeliveryOptions, ChannelAddressInput};
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::http_adapter::http_adapter;
use adam_channel::invocation::{
    AgentInvocationStatus, INVOCATION_TOKEN_ATTRIBUTE, InvocationReadable, InvocationRun,
    InvocationRunError, InvocationRunStatus, InvocationRuns, WorkflowAgentInvocationExecution,
    WorkflowAgentInvocationExecutionInput,
};
use adam_channel::route_context::RouteSessionCreator;
use adam_protocol::SessionAuthContext;
use adam_workflow::{RunReadableOptions, RunStatus, WorldError};
use async_trait::async_trait;

struct Runs(Arc<Engine>);

fn lookup(error: WorldError) -> InvocationRunError {
    match error {
        WorldError::RunNotFound(id) => InvocationRunError::NotFound(id),
        WorldError::RunExpired(id) => InvocationRunError::Expired(id),
        error => InvocationRunError::Other(Box::new(error)),
    }
}

#[async_trait]
impl InvocationRuns for Runs {
    async fn get(&self, id: &str) -> Result<InvocationRun, InvocationRunError> {
        let run = self.0.store().get_run(id).await.map_err(lookup)?;
        Ok(InvocationRun {
            run_id: run.run_id,
            attributes: run.attributes,
            created_at: run.created_at,
            expired_at: run.expired_at,
            status: match run.status {
                RunStatus::Pending => InvocationRunStatus::Pending,
                RunStatus::Running => InvocationRunStatus::Running,
                RunStatus::Completed => InvocationRunStatus::Completed,
                RunStatus::Failed => InvocationRunStatus::Failed,
                RunStatus::Cancelled => InvocationRunStatus::Cancelled,
            },
        })
    }
    async fn readable(&self, id: &str, start_index: i64) -> Result<InvocationReadable, BoxError> {
        let tail_index = self
            .0
            .store()
            .stream_info(id, &adam_workflow::stream_name(None))
            .await?
            .tail_index;
        let start_index = if start_index < 0 {
            (tail_index + 1 + start_index).max(0)
        } else {
            start_index
        };
        Ok(InvocationReadable {
            tail_index,
            chunks: self
                .0
                .readable(
                    id,
                    RunReadableOptions {
                        start_index: Some(start_index),
                        ..Default::default()
                    },
                )
                .map(|chunk| chunk.map_err(|error| Box::new(error) as BoxError))
                .boxed(),
        })
    }
    async fn return_value(&self, id: &str) -> Result<Value, BoxError> {
        Ok(self.0.get_run(id).return_value().await?)
    }
    async fn cancel(&self, id: &str) -> Result<(), InvocationRunError> {
        self.0.cancel_run(id, None).await.map_err(lookup)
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

async fn consecutive_invocation_turns(structured: bool, end_after: bool) {
    let h = harness().await;
    let creator = h.runtime.clone();
    let operations = create_channel_operations(ChannelAddressInput {
        adapter: http_adapter(),
        channel_name: "mcp".into(),
        runtime: h.runtime.clone(),
        metadata: None,
        turn_policy: None,
        task_delivery_policy: None,
    });
    let execution = WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
        create_session: Arc::new(RouteSessionCreator::new(move |input| {
            let creator = creator.clone();
            async move {
                creator
                    .create_session(input.into_run_input(http_adapter(), Some("mcp".into()), None))
                    .await
            }
        })),
        from: operations.from.clone(),
        runs: Arc::new(Runs(h.engine.clone())),
    });
    let schema=structured.then(||json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone());
    let created = execution
        .create(Some(&caller("alice")), UserContent::text("first"), schema)
        .await
        .unwrap();
    let id = &created.invocation_id;
    drive(&h.engine, id).await;
    let run = h.engine.store().get_run_metadata(id).await.unwrap();
    assert!(
        !run.status.is_terminal(),
        "a settled invocation turn ended its workflow: {:?}",
        run.status
    );
    let current = execution
        .read(Some(&caller("alice")), id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.status(), AgentInvocationStatus::Completed);
    assert_eq!(
        current.result(),
        Some(&if structured {
            json!({"count":1,"title":"structured-output"})
        } else {
            json!("You said: first")
        })
    );
    assert!(
        execution
            .read(Some(&caller("bob")), id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        execution
            .cancel(Some(&caller("bob")), id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        execution.cancel(Some(&caller("alice")), id).await.unwrap(),
        Some(current)
    );
    let token =
        h.engine.store().get_run(id).await.unwrap().attributes[INVOCATION_TOKEN_ATTRIBUTE].clone();
    let second = (operations.from)(&token)
        .unwrap()
        .address()
        .send_delivery(
            "second",
            ChannelAddressDeliveryOptions::with_auth(Some(caller("alice"))),
        )
        .await
        .unwrap();
    assert_eq!(second.receipt().session_id, *id);
    drive(&h.engine, id).await;
    let current = execution
        .read(Some(&caller("alice")), id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.status(), AgentInvocationStatus::Completed);
    assert_eq!(
        current.result(),
        Some(&json!("You said: second")),
        "the next turn must not inherit the previous output schema"
    );
    assert!(
        !h.engine
            .store()
            .get_run_metadata(id)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
    if end_after {
        let ended = (operations.from)(&token)
            .unwrap()
            .address()
            .end_delivery(
                None,
                adam_channel::delivery::DeliveryControlOptions {
                    auth: Some(Some(caller("alice"))),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(ended.receipt().session_id, *id);
        drive(&h.engine, id).await;
        assert_eq!(
            h.engine.store().get_run(id).await.unwrap().status,
            RunStatus::Completed
        );
        let final_view = execution
            .read(Some(&caller("alice")), id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(final_view.status(), AgentInvocationStatus::Completed);
        assert_eq!(final_view.result(), Some(&json!("You said: second")));
    }
}

#[tokio::test]
async fn native_invocation_turn_completion_leaves_its_session_usable() {
    consecutive_invocation_turns(false, false).await;
}

#[tokio::test]
async fn explicit_invocation_schema_resets_before_the_next_native_turn() {
    consecutive_invocation_turns(true, false).await;
}

#[tokio::test]
async fn a_retained_ended_invocation_keeps_its_latest_completed_turn_result() {
    install_bundle().await;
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
        Some("retained-persistent-invocation"),
        Box::pin(consecutive_invocation_turns(false, true)),
    )
    .await;
}
