//! The runtime-owned projection of one resolved connection (`runtime/types.ts`).
//!
//! `adam-runtime` owns the full `ResolvedConnectionDefinition` (it also carries the compiled
//! module source ref); the connections tier sits below the runtime in the DAG, so it works
//! against this smaller value, which the runtime builds with [`ResolvedConnection::new`].

use std::sync::Arc;

use adam_definitions::approval::Approval;
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionAuthorizationContext, ConnectionDefinition,
    ConnectionProtocol, ConnectionToolCallDefinition, HeadersDefinition, OpenApiSpecSource,
    ToolFilter,
};

/// One connection as the registry and its clients see it.
#[derive(Clone)]
pub struct ResolvedConnection {
    pub connection_name: String,
    pub description: String,
    pub definition: Arc<ConnectionDefinition>,
    /// Opaque identity used to pin authorization and credential state to this resolved instance.
    pub instance_id: Option<String>,
    pub source_id: String,
    pub logical_path: String,
}

impl std::fmt::Debug for ResolvedConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedConnection")
            .field("connection_name", &self.connection_name)
            .field("protocol", &self.protocol())
            .field("instance_id", &self.instance_id)
            .field("logical_path", &self.logical_path)
            .finish()
    }
}

impl ResolvedConnection {
    pub fn new(
        connection_name: impl Into<String>,
        description: impl Into<String>,
        definition: Arc<ConnectionDefinition>,
    ) -> Self {
        Self {
            connection_name: connection_name.into(),
            description: description.into(),
            definition,
            instance_id: None,
            source_id: String::new(),
            logical_path: String::new(),
        }
    }

    pub fn with_instance_id(mut self, instance_id: Option<String>) -> Self {
        self.instance_id = instance_id;
        self
    }

    pub fn with_source(
        mut self,
        source_id: impl Into<String>,
        logical_path: impl Into<String>,
    ) -> Self {
        self.source_id = source_id.into();
        self.logical_path = logical_path.into();
        self
    }

    pub fn protocol(&self) -> ConnectionProtocol {
        self.definition.protocol()
    }

    /// The MCP endpoint, or the OpenAPI base URL.
    pub fn url(&self) -> String {
        self.definition.authorization_url()
    }

    pub fn authorization(&self) -> Option<&ConnectionAuthDefinition> {
        self.definition.auth()
    }

    pub fn approval(&self) -> Option<&Approval> {
        self.definition.approval()
    }

    pub fn headers(&self) -> Option<&HeadersDefinition> {
        match &*self.definition {
            ConnectionDefinition::Mcp(connection) => connection.headers.as_ref(),
            ConnectionDefinition::OpenApi(connection) => connection.headers.as_ref(),
        }
    }

    pub fn tool_call(&self) -> Option<&ConnectionToolCallDefinition> {
        match &*self.definition {
            ConnectionDefinition::Mcp(connection) => connection.tool_call.as_ref(),
            ConnectionDefinition::OpenApi(connection) => connection.tool_call.as_ref(),
        }
    }

    /// The connection's operation/tool filter, from `tools` (MCP) or `operations` (OpenAPI).
    pub fn tools(&self) -> Option<&ToolFilter> {
        match &*self.definition {
            ConnectionDefinition::Mcp(connection) => connection.tools.as_ref(),
            ConnectionDefinition::OpenApi(connection) => connection.operations.as_ref(),
        }
    }

    pub fn forward_principal(&self) -> bool {
        self.definition.forward_principal()
    }

    pub fn protocol_version_discovery(&self) -> Option<bool> {
        match &*self.definition {
            ConnectionDefinition::Mcp(connection) => connection.protocol_version_discovery,
            ConnectionDefinition::OpenApi(_) => None,
        }
    }

    pub fn spec(&self) -> Option<&OpenApiSpecSource> {
        match &*self.definition {
            ConnectionDefinition::Mcp(_) => None,
            ConnectionDefinition::OpenApi(connection) => Some(&connection.spec),
        }
    }

    /// The names of the application-provided arguments configured for this connection.
    pub fn provided_argument_names(&self) -> Vec<String> {
        self.tool_call()
            .and_then(|tool_call| tool_call.provided_arguments.as_ref())
            .map(|arguments| arguments.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// The per-connection metadata handed to every authorization callback.
    pub fn authorization_context(&self) -> ConnectionAuthorizationContext {
        ConnectionAuthorizationContext { url: self.url() }
    }

    /// The cache and callback scope for this resolved connection.
    pub fn authorization_scope(&self) -> &str {
        self.instance_id.as_deref().unwrap_or(&self.connection_name)
    }
}
