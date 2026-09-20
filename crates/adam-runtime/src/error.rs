//! Runtime resolution errors (`runtime/resolve-helpers.ts`, `runtime/resolve-agent-graph.ts`).

/// Error raised when compiled artifacts cannot be hydrated into a runtime-owned agent model.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[error("{message}")]
pub struct ResolveAgentError {
    pub message: String,
    pub logical_path: Option<String>,
    pub source_id: Option<String>,
    pub node_id: Option<String>,
}

impl ResolveAgentError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            logical_path: None,
            source_id: None,
            node_id: None,
        }
    }
    pub fn at(message: impl Into<String>, logical_path: &str, source_id: &str) -> Self {
        Self {
            message: message.into(),
            logical_path: Some(logical_path.to_string()),
            source_id: Some(source_id.to_string()),
            node_id: None,
        }
    }
    pub fn with_node(mut self, node_id: impl Into<String>) -> Self {
        self.node_id = Some(node_id.into());
        self
    }
}

/// Error raised when the flattened compiled graph cannot be hydrated into a runtime graph.
pub type ResolveRuntimeAgentGraphError = ResolveAgentError;
