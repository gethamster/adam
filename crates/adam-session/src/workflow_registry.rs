//! Registering every session-tier workflow (`execution/workflow-registry.ts`).

use std::sync::Arc;

use adam_protocol::stable_workflow_names::{
    activity_collector_workflow_id, session_timeout_workflow_id, workflow_entry_workflow_id,
};
use adam_workflow::{FnWorkflow, Workflow, WorkflowRegistry};

struct SessionWorkflow {
    id: String,
}

impl Workflow for SessionWorkflow {
    fn id(&self) -> &str {
        &self.id
    }
    fn supports_session_continuations(&self) -> bool {
        true
    }
    fn prepare_session_resume(
        &self,
        engine: Arc<adam_workflow::Engine>,
        run_id: String,
        resume: adam_workflow::SessionResume,
    ) -> futures::future::BoxFuture<
        'static,
        Result<adam_workflow::PreparedSessionResume, adam_workflow::WorldError>,
    > {
        Box::pin(crate::session::continuation::prepare_resume(
            engine, run_id, resume,
        ))
    }
    fn run(
        &self,
        ctx: adam_workflow::WorkflowCtx,
        input: adam_workflow::JsonValue,
    ) -> futures::future::BoxFuture<
        'static,
        Result<adam_workflow::JsonValue, adam_workflow::WorkflowError>,
    > {
        Box::pin(workflow_entry(ctx, input))
    }
}

use crate::activity_collector::activity_collector_workflow;
use crate::session::entry::workflow_entry;
use crate::session::timeout_workflow::session_timeout_workflow;
use crate::tools::workflow::start::workflow_tool_run_workflow_id;
use crate::tools::workflow::workflow::workflow_tool_run_workflow;

/// Registers the session entry workflow, the session-deadline timer, the activity collector and
/// the workflow-tool run workflow on `registry`.
pub fn register_session_workflows(registry: &WorkflowRegistry) {
    registry.register(Arc::new(SessionWorkflow {
        id: workflow_entry_workflow_id(),
    }));
    registry.register(Arc::new(FnWorkflow::new(
        session_timeout_workflow_id(),
        |ctx, input| Box::pin(session_timeout_workflow(ctx, input)),
    )));
    registry.register(Arc::new(FnWorkflow::new(
        activity_collector_workflow_id(),
        |ctx, input| Box::pin(activity_collector_workflow(ctx, input)),
    )));
    registry.register(Arc::new(FnWorkflow::new(
        workflow_tool_run_workflow_id(),
        |ctx, input| Box::pin(workflow_tool_run_workflow(ctx, input)),
    )));
}

/// Registers the framework tool bodies whose execution is a durable workflow.
pub fn register_framework_workflow_tools() {
    crate::tools::sleep_workflow::register_sleep_workflow();
    crate::tools::agent_router_workflow::register_agent_router_workflow();
    crate::tools::dynamic_workflow::register_dynamic_workflow();
}
