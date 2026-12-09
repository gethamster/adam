//! Workflow registry: stable workflow ids (`workflow//adam//<name>`) to bodies.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;

use crate::ctx::WorkflowCtx;
use crate::error::WorkflowError;
use crate::model::JsonValue;

/// A durable workflow body. Bodies are deterministic: every effect goes through the context.
pub trait Workflow: Send + Sync + 'static {
    /// Native Sessions opt into explicit continuations. Authored workflows keep replay semantics.
    fn supports_session_continuations(&self) -> bool {
        false
    }

    /// Resolve only the selected current state, outside deterministic body polling. Implementors
    /// can return a typed application state for `WorkflowCtx::session_resume`.
    fn prepare_session_resume(
        &self,
        _engine: Arc<crate::Engine>,
        _run_id: String,
        resume: crate::SessionResume,
    ) -> BoxFuture<'static, Result<crate::PreparedSessionResume, crate::WorldError>> {
        Box::pin(async move { Ok(Arc::new(resume) as crate::PreparedSessionResume) })
    }

    /// Stable workflow id, e.g. `workflow//adam//workflowEntry`.
    fn id(&self) -> &str;
    fn run(
        &self,
        ctx: WorkflowCtx,
        input: JsonValue,
    ) -> BoxFuture<'static, Result<JsonValue, WorkflowError>>;
}

/// A workflow built from a closure.
pub struct FnWorkflow<F> {
    id: String,
    body: F,
}

impl<F> FnWorkflow<F>
where
    F: Fn(WorkflowCtx, JsonValue) -> BoxFuture<'static, Result<JsonValue, WorkflowError>>
        + Send
        + Sync
        + 'static,
{
    pub fn new(id: impl Into<String>, body: F) -> Self {
        Self {
            id: id.into(),
            body,
        }
    }
}

impl<F> Workflow for FnWorkflow<F>
where
    F: Fn(WorkflowCtx, JsonValue) -> BoxFuture<'static, Result<JsonValue, WorkflowError>>
        + Send
        + Sync
        + 'static,
{
    fn id(&self) -> &str {
        &self.id
    }
    fn run(
        &self,
        ctx: WorkflowCtx,
        input: JsonValue,
    ) -> BoxFuture<'static, Result<JsonValue, WorkflowError>> {
        (self.body)(ctx, input)
    }
}

/// Formats a stable workflow id the way eve does (`workflow//<package>//<name>`).
pub fn workflow_id(package: &str, name: &str) -> String {
    format!("workflow//{package}//{name}")
}

#[derive(Clone, Default)]
pub struct WorkflowRegistry {
    workflows: Arc<RwLock<BTreeMap<String, Arc<dyn Workflow>>>>,
}

impl WorkflowRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, workflow: Arc<dyn Workflow>) -> &Self {
        self.workflows
            .write()
            .insert(workflow.id().to_string(), workflow);
        self
    }

    pub fn register_fn<F>(&self, id: impl Into<String>, body: F) -> &Self
    where
        F: Fn(WorkflowCtx, JsonValue) -> BoxFuture<'static, Result<JsonValue, WorkflowError>>
            + Send
            + Sync
            + 'static,
    {
        self.register(Arc::new(FnWorkflow::new(id, body)))
    }

    pub fn get(&self, id: &str) -> Option<Arc<dyn Workflow>> {
        self.workflows.read().get(id).cloned()
    }

    pub fn ids(&self) -> Vec<String> {
        self.workflows.read().keys().cloned().collect()
    }
}
