//! Private data-only draft retained across a workflow approval. It never authorizes a start.

use adam_protocol::{JsonObject, WorkflowTaskRequest};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowCallDraft {
    pub task: WorkflowTaskRequest,
    pub input_schema: JsonObject,
}

impl WorkflowCallDraft {
    pub fn matches(&self, current: &Self) -> bool {
        self.task.admission.is_none()
            && current.task.admission.is_none()
            && self.task.clone().admitted().admission == current.task.clone().admitted().admission
            && self.input_schema == current.input_schema
    }
}
