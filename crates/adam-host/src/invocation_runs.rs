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
