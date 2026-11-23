//! The workflow-engine side of protocol-neutral agent invocations.
//!
//! eve's `WorkflowAgentInvocationExecution` reads the workflow world directly (`getWorld()`,
//! `getRun(id)`). adam's execution lives in the channel tier
//! ([`adam_channel::invocation::WorkflowAgentInvocationExecution`]), which cannot reach the
//! engine, so the host adapts its [`Engine`] to the [`InvocationRuns`] seam and hands it to every
//! route as [`adam_channel::route_context::RouteInvocationRuns`].

use std::sync::Arc;

use adam_channel::BoxError;
use adam_channel::invocation::{
    InvocationReadable, InvocationRun, InvocationRunError, InvocationRunStatus, InvocationRuns,
};
use adam_workflow::{Engine, RunReadableOptions, RunStatus, WorldError};
use async_trait::async_trait;
use futures::StreamExt;
use serde_json::Value as JsonValue;

/// [`InvocationRuns`] over one durable workflow engine.
#[derive(Clone)]
pub struct EngineInvocationRuns {
    engine: Arc<Engine>,
}

impl EngineInvocationRuns {
    pub fn new(engine: Arc<Engine>) -> Self {
        Self { engine }
    }
}

fn lookup_error(error: WorldError) -> InvocationRunError {
    match error {
        WorldError::RunNotFound(run_id) => InvocationRunError::NotFound(run_id),
        WorldError::RunExpired(run_id) => InvocationRunError::Expired(run_id),
        other => InvocationRunError::Other(Box::new(other)),
    }
}

fn run_status(status: RunStatus) -> InvocationRunStatus {
    match status {
        RunStatus::Pending => InvocationRunStatus::Pending,
        RunStatus::Running => InvocationRunStatus::Running,
        RunStatus::Completed => InvocationRunStatus::Completed,
        RunStatus::Failed => InvocationRunStatus::Failed,
        RunStatus::Cancelled => InvocationRunStatus::Cancelled,
    }
}

#[async_trait]
impl InvocationRuns for EngineInvocationRuns {
    async fn metadata(&self, run_id: &str) -> Result<InvocationRun, InvocationRunError> {
        let run = self
            .engine
            .store()
            .get_run_metadata(run_id)
            .await
            .map_err(lookup_error)?;
        Ok(InvocationRun {
            run_id: run.run_id,
            status: run_status(run.status),
            attributes: run.attributes,
            created_at: run.created_at,
            expired_at: run.expired_at,
        })
    }

    async fn get(&self, run_id: &str) -> Result<InvocationRun, InvocationRunError> {
        let run = self
            .engine
            .store()
            .get_run(run_id)
            .await
            .map_err(lookup_error)?;
        Ok(InvocationRun {
            run_id: run.run_id,
            status: run_status(run.status),
            attributes: run.attributes,
            created_at: run.created_at,
            expired_at: run.expired_at,
        })
    }

    async fn readable(
        &self,
        run_id: &str,
        start_index: i64,
    ) -> Result<InvocationReadable, BoxError> {
        // The tail comes straight from the store (the readable's own `get_tail_index` would hold
        // a non-`Sync` reader across the await).
        let tail_index = self
            .engine
            .store()
            .stream_info(run_id, &adam_workflow::stream_name(None))
            .await?
            .tail_index;
        // Resolve relative positions against the same tail returned to the invocation reader.
        // RunReadable otherwise resolves a negative offset lazily against a later append.
        let start_index = if start_index < 0 {
            tail_index
                .checked_add(1)
                .and_then(|count| count.checked_add(start_index))
                .map(|index| index.max(0))
                .ok_or("Invocation history has an invalid recorded tail.")?
        } else {
            start_index
        };
        let readable = self.engine.readable(
            run_id,
            RunReadableOptions {
                start_index: Some(start_index),
                ..Default::default()
            },
        );
        Ok(InvocationReadable {
            tail_index,
            chunks: readable
                .map(|chunk| chunk.map_err(|error| Box::new(error) as BoxError))
                .boxed(),
        })
    }

    async fn return_value(&self, run_id: &str) -> Result<JsonValue, BoxError> {
        Ok(self.engine.get_run(run_id).return_value().await?)
    }

    async fn cancel(&self, run_id: &str) -> Result<(), InvocationRunError> {
        self.engine
            .cancel_run(run_id, None)
            .await
            .map_err(lookup_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_channel::invocation::metadata::{
        INVOCATION_OWNER_ATTRIBUTE, INVOCATION_TOKEN_ATTRIBUTE, invocation_owner_key,
    };
    use adam_protocol::SessionAuthContext;
    use adam_workflow::{EngineConfig, MemoryStore, RunWritable, StartOptions, WorkflowRegistry};
    use bytes::Bytes;
    use serde_json::json;

    fn caller() -> SessionAuthContext {
        SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test".into(),
            issuer: None,
            principal_id: "alice".into(),
            principal_type: "user".into(),
            subject: None,
        }
    }

    async fn native_history() -> (Arc<Engine>, RunWritable, String) {
        let registry = WorkflowRegistry::new();
        registry.register_fn("invocation-history", |_, _| {
            Box::pin(async { Ok(JsonValue::Null) })
        });
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig::for_deployment("history-test"),
        );
        let run = engine
            .start(
                "invocation-history",
                JsonValue::Null,
                StartOptions {
                    allow_reserved_attributes: true,
                    attributes: [
                        (
                            INVOCATION_OWNER_ATTRIBUTE.into(),
                            invocation_owner_key(Some(&caller())),
                        ),
                        (
                            INVOCATION_TOKEN_ATTRIBUTE.into(),
                            "opaque-invocation".into(),
                        ),
                    ]
                    .into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let run_id = run.run_id().to_string();
        let writer = RunWritable::new(engine.store().clone(), run_id.clone(), None);
        (engine, writer, run_id)
    }

    #[tokio::test]
    async fn invocation_history_anchors_the_negative_start_to_its_captured_physical_tail() {
        let (engine, writer, run_id) = native_history().await;
        for index in 0..80 {
            writer.write(index.to_string()).await.unwrap();
        }
        let runs = EngineInvocationRuns::new(engine);
        let readable = runs.readable(&run_id, -64).await.unwrap();
        assert_eq!(readable.tail_index, 79);
        writer.write("late").await.unwrap();
        let chunks = readable.chunks.take(64).collect::<Vec<_>>().await;
        assert_eq!(
            chunks.first().unwrap().as_ref().unwrap(),
            &Bytes::from_static(b"16")
        );
        assert_eq!(
            chunks.last().unwrap().as_ref().unwrap(),
            &Bytes::from_static(b"79")
        );
    }

    #[tokio::test]
    async fn invocation_history_projects_packed_native_chunks_only_for_the_original_caller() {
        use adam_channel::invocation::{
            AgentInvocationState, WorkflowAgentInvocationExecution,
            WorkflowAgentInvocationExecutionInput,
        };
        use adam_channel::route_context::RouteSessionCreator;
        let (engine, writer, run_id) = native_history().await;
        let started = json!({"type":"turn.started","data":{"turnId":"turn-native","sequence":0}});
        let request = json!({"type":"input.requested","data":{"turnId":"turn-native","sequence":0,"stepIndex":0,"requests":[{
            "action":{"kind":"tool-call","callId":"call-native","toolName":"ask_question","input":{}},
            "kind":"question","requestId":"question-native","prompt":"Proceed?"
        }]},"meta":{"at":"t","id":"request-source"}});
        writer
            .write(format!("{started}\n{request}\n"))
            .await
            .unwrap();
        let execution =
            WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
                create_session: Arc::new(RouteSessionCreator::new(|_| async {
                    Err("unexpected create".into())
                })),
                from: Arc::new(|_| Err("unexpected dispatch".into())),
                runs: Arc::new(EngineInvocationRuns::new(engine)),
            });
        let invocation = execution
            .read(Some(&caller()), &run_id)
            .await
            .unwrap()
            .unwrap();
        let AgentInvocationState::InputRequired { input_requests, .. } = invocation.state else {
            panic!("packed native input was lost: {invocation:?}")
        };
        assert_eq!(input_requests.len(), 1);
        assert_eq!(input_requests.values().next().unwrap().prompt, "Proceed?");
        let other = SessionAuthContext {
            principal_id: "bob".into(),
            ..caller()
        };
        assert!(
            execution
                .read(Some(&other), &run_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn invocation_projects_a_settled_turn_from_its_complete_native_prefix_then_reopens() {
        use adam_channel::invocation::{
            AgentInvocationStatus, WorkflowAgentInvocationExecution,
            WorkflowAgentInvocationExecutionInput,
        };
        use adam_channel::route_context::RouteSessionCreator;
        let (engine, writer, run_id) = native_history().await;
        let opening = json!({"type":"turn.started","data":{"turnId":"native-turn","sequence":0}});
        let output = json!({"type":"result.completed","data":{"turnId":"native-turn","sequence":0,"stepIndex":0,"result":{"retained":true}}});
        writer
            .write(format!("{opening}\n{output}\n"))
            .await
            .unwrap();
        for index in 0..130 {
            let step = json!({"type":"step.started","data":{"turnId":"native-turn","sequence":0,"stepIndex":index,"modelId":"mock"}});
            writer.write(format!("{step}\n")).await.unwrap();
        }
        let close = json!({"type":"turn.completed","data":{"turnId":"native-turn","sequence":0}});
        writer.write(format!("{close}\n")).await.unwrap();
        let execution =
            WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
                create_session: Arc::new(RouteSessionCreator::new(|_| async {
                    Err("unexpected create".into())
                })),
                from: Arc::new(|_| Err("a completed turn cannot submit cancellation".into())),
                runs: Arc::new(EngineInvocationRuns::new(engine.clone())),
            });
        let current = execution
            .read(Some(&caller()), &run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.status(), AgentInvocationStatus::Completed);
        assert_eq!(current.result(), Some(&json!({"retained":true})));
        assert_eq!(
            execution.cancel(Some(&caller()), &run_id).await.unwrap(),
            Some(current)
        );
        assert_eq!(
            engine.store().get_run(&run_id).await.unwrap().status,
            RunStatus::Pending
        );
        let other = SessionAuthContext {
            principal_id: "bob".into(),
            ..caller()
        };
        assert!(
            execution
                .read(Some(&other), &run_id)
                .await
                .unwrap()
                .is_none()
        );
        let next = json!({"type":"turn.started","data":{"turnId":"next-native-turn","sequence":1}});
        writer
            .write(format!("{next}\n{output}\n{close}\n"))
            .await
            .unwrap();
        let current = execution
            .read(Some(&caller()), &run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.status(), AgentInvocationStatus::Working);
        assert_eq!(current.result(), None);
    }

    #[tokio::test]
    async fn native_invocation_history_keeps_a_new_sign_in_after_the_old_attempt_completes() {
        use adam_channel::invocation::{
            AgentInvocationState, WorkflowAgentInvocationExecution,
            WorkflowAgentInvocationExecutionInput,
        };
        use adam_channel::route_context::RouteSessionCreator;
        let (engine, writer, id) = native_history().await;
        let required = |attempt: &str| json!({"type":"authorization.required","data":{"name":"linear","attemptId":attempt,"description":attempt,"turnId":"turn-native","sequence":0,"stepIndex":0}});
        let completed = |attempt: &str| json!({"type":"authorization.completed","data":{"name":"linear","attemptId":attempt,"outcome":"authorized","turnId":"turn-native","sequence":0,"stepIndex":0}});
        let opening = json!({"type":"turn.started","data":{"turnId":"turn-native","sequence":0}});
        let old = required("old");
        let new = required("new");
        let old_done = completed("old");
        writer
            .write(format!("{opening}\n{old}\n{new}\n{old_done}\n"))
            .await
            .unwrap();
        let execution =
            WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
                create_session: Arc::new(RouteSessionCreator::new(|_| async {
                    Err("unexpected create".into())
                })),
                from: Arc::new(|_| Err("unexpected dispatch".into())),
                runs: Arc::new(EngineInvocationRuns::new(engine)),
            });
        let current = execution.read(Some(&caller()), &id).await.unwrap().unwrap();
        let AgentInvocationState::AuthorizationRequired { authorizations, .. } = current.state
        else {
            panic!("active native sign-in disappeared")
        };
        assert_eq!(authorizations.len(), 1);
        assert_eq!(authorizations[0].description, "new");
        let other = SessionAuthContext {
            principal_id: "bob".into(),
            ..caller()
        };
        assert!(execution.read(Some(&other), &id).await.unwrap().is_none());
        writer
            .write(format!("{}\n", completed("new")))
            .await
            .unwrap();
        assert!(matches!(
            execution
                .read(Some(&caller()), &id)
                .await
                .unwrap()
                .unwrap()
                .state,
            AgentInvocationState::Working { .. }
        ));
    }
}
