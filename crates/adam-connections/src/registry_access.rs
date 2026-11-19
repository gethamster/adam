//! The registry projection framework tools see
//! (`adam_tools::connections::ConnectionRegistryAccess`).
//!
//! `connection_search` and the wrapped connection tools reach the registry through this trait
//! object, bound under `eve.internal.connectionRegistry` for the current step, so the framework
//! tool bundle never imports connection client setup.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::approval::Approval;
use adam_definitions::connection::{ConnectionAuthError, ConnectionToolMetadata};
use adam_protocol::JsonValue;
use adam_tools::connections::{
    ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall, ConnectionToolError,
    StartedAuthorization,
};

use crate::client::ConnectionToolExecuteOptions;
use crate::registry::ConnectionRegistry;
use crate::resolve_authorization::resolve_connection_authorization;
use crate::resolved::ResolvedConnection;
use crate::scoped_authorization::{
    ScopedAuthorization, authorization_callback_unavailable, complete_scoped_authorization,
    start_scoped_authorization,
};

/// Adapts [`ConnectionRegistry`] to the framework-tool contract.
pub struct RegistryAccess {
    registry: Arc<ConnectionRegistry>,
}

impl RegistryAccess {
    pub fn new(registry: Arc<ConnectionRegistry>) -> Self {
        Self { registry }
    }

    /// The registry behind this access object.
    pub fn registry(&self) -> &Arc<ConnectionRegistry> {
        &self.registry
    }

    async fn scoped(
        &self,
        connection_name: &str,
    ) -> Result<Option<ScopedAuthorization>, ConnectionAuthError> {
        let Some(connection) = self.registry.get_connection(connection_name) else {
            return Ok(None);
        };
        let Some(authorization) = resolve_connection_authorization(&connection, None).await? else {
            return Ok(None);
        };
        Ok(Some(scoped_for(&connection, authorization)))
    }
}

/// Builds the scoped authorization for one connection.
pub fn scoped_for(
    connection: &ResolvedConnection,
    authorization: Arc<dyn adam_definitions::connection::Authorization>,
) -> ScopedAuthorization {
    ScopedAuthorization {
        bound_responder: None,
        principal_binding: Default::default(),
        instance_id: connection.instance_id.clone(),
        scope: connection.connection_name.clone(),
        authorization,
        connection: connection.authorization_context(),
    }
}

/// Builds the summary `connection_search` shows the model.
pub fn connection_summary(connection: &ResolvedConnection) -> ConnectionSummary {
    let url = connection.url();
    ConnectionSummary {
        connection_name: connection.connection_name.clone(),
        description: connection.description.clone(),
        instance_id: connection.instance_id.clone(),
        url: (!url.is_empty()).then_some(url),
    }
}

impl ConnectionRegistryAccess for RegistryAccess {
    fn connection_names(&self) -> Vec<String> {
        self.registry.get_connection_names()
    }

    fn connections(&self) -> Vec<ConnectionSummary> {
        self.registry
            .get_connections()
            .iter()
            .map(connection_summary)
            .collect()
    }

    fn tool_metadata(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        let connection_name = connection_name.to_string();
        Box::pin(async move {
            let client = self
                .registry
                .get_client(&connection_name)
                .await
                .map_err(|error| ConnectionToolError::Other(error.into()))?;
            client.get_tool_metadata().await
        })
    }

    fn execute_tool(
        &self,
        connection_name: &str,
        tool_name: &str,
        input: JsonValue,
        call: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        let connection_name = connection_name.to_string();
        let tool_name = tool_name.to_string();
        Box::pin(async move {
            let client = self
                .registry
                .get_client(&connection_name)
                .await
                .map_err(|error| ConnectionToolError::Other(error.into()))?;
            client
                .execute_tool(
                    &tool_name,
                    input,
                    ConnectionToolExecuteOptions {
                        abort: call.abort,
                        call_id: call.call_id,
                    },
                )
                .await
        })
    }

    fn projects_model_output(&self, connection_name: &str) -> bool {
        self.registry
            .get_connection(connection_name)
            .is_some_and(|connection| {
                connection.protocol() == adam_definitions::connection::ConnectionProtocol::Mcp
            })
    }

    fn to_model_output(
        &self,
        connection_name: &str,
        _tool_name: &str,
        output: &JsonValue,
    ) -> Option<adam_definitions::tool::ToolModelOutput> {
        self.projects_model_output(connection_name)
            .then(|| crate::mcp_model_output::mcp_result_model_output(output))
    }

    fn provided_argument_names(&self, connection_name: &str) -> Vec<String> {
        self.registry
            .get_connection(connection_name)
            .map(|connection| connection.provided_argument_names())
            .unwrap_or_default()
    }

    fn connection_approval(&self, connection_name: &str) -> Option<Approval> {
        self.registry.get_connection_approval(connection_name)
    }

    fn can_start_authorization(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        let connection_name = connection_name.to_string();
        Box::pin(async move {
            Ok(self.scoped(&connection_name).await?.is_some_and(|scoped| {
                adam_definitions::connection::supports_interactive_authorization(
                    scoped.authorization.as_ref(),
                )
            }))
        })
    }

    fn start_authorization(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>> {
        let connection_name = connection_name.to_string();
        Box::pin(async move {
            let scoped = match self.scoped(&connection_name).await {
                Ok(Some(scoped)) => scoped,
                Ok(None) => return None,
                Err(error) => return Some(Err(error)),
            };
            match start_scoped_authorization(&scoped).await {
                Ok(Some(signal)) => Some(Ok(StartedAuthorization {
                    challenges: signal.challenges,
                })),
                // An interactive provider that cannot mint its callback fails closed
                // (`handleAuthorizationError`), so the search reports the error.
                Ok(None)
                    if adam_definitions::connection::supports_interactive_authorization(
                        scoped.authorization.as_ref(),
                    ) =>
                {
                    Some(Err(authorization_callback_unavailable(&scoped.scope)))
                }
                Ok(None) => None,
                Err(error) => Some(Err(error)),
            }
        })
    }

    fn complete_pending_authorization(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        let connection_name = connection_name.to_string();
        Box::pin(async move {
            let instance = self
                .registry
                .get_connection(&connection_name)
                .and_then(|c| c.instance_id.clone());
            if adam_harness::authorization::get_authorization_results()
                .iter()
                .any(|result| {
                    result.name == connection_name
                        && result.result.instance_id.is_some()
                        && result.result.instance_id != instance
                })
            {
                return Err(ConnectionAuthError::Other(format!(
                    "Authorization for \"{connection_name}\" cannot complete because its resolved connection changed while sign-in was pending. Start sign-in again."
                )));
            }
            let Some(scoped) = self.scoped(&connection_name).await? else {
                return Ok(false);
            };
            let completed = complete_scoped_authorization(&scoped).await?;
            if completed {
                // Anonymous discovery can cache a smaller tool catalog. A completed grant
                // must reconnect and reload even when the step context itself is unchanged.
                let client = self
                    .registry
                    .get_client(&connection_name)
                    .await
                    .map_err(ConnectionAuthError::Other)?;
                client.close().await;
            }
            Ok(completed)
        })
    }
}

/// Binds the registry into the active context so framework tools can reach it.
pub fn install_connection_registry(
    ctx: &mut adam_context::ContextContainer,
    registry: Arc<ConnectionRegistry>,
) {
    ctx.set_virtual_context(
        &adam_tools::connections::CONNECTION_REGISTRY_KEY,
        Arc::new(RegistryAccess::new(registry)) as Arc<dyn ConnectionRegistryAccess>,
    );
}

#[cfg(test)]
mod tests {
    use adam_context::{ContextContainer, ContextReaderExt};
    use adam_definitions::connection::{
        ConnectionDefinition, McpClientConnectionDefinition, OpenApiConnectionDefinition,
        OpenApiSpecSource,
    };
    use serde_json::json;

    use super::*;

    fn mcp(name: &str) -> ResolvedConnection {
        ResolvedConnection::new(
            name,
            "Linear",
            Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                url: "https://mcp.linear.app/mcp".into(),
                protocol_version_discovery: None,
                forward_principal: None,
                description: "Linear".into(),
                auth: None,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: None,
                tools: None,
            })),
        )
        .with_instance_id(Some("connection:linear".into()))
    }

    fn openapi(name: &str) -> ResolvedConnection {
        ResolvedConnection::new(
            name,
            "API",
            Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
                spec: OpenApiSpecSource::Inline(json!({ "openapi": "3.0.3", "paths": {} })),
                base_url: Some("https://api.example.com".into()),
                description: "API".into(),
                auth: None,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: None,
                operations: None,
            })),
        )
    }

    #[tokio::test]
    async fn projects_the_summary_connection_search_shows() {
        let access = RegistryAccess::new(Arc::new(ConnectionRegistry::new(vec![mcp("linear")])));
        assert_eq!(
            access.connections(),
            vec![ConnectionSummary {
                connection_name: "linear".into(),
                description: "Linear".into(),
                instance_id: Some("connection:linear".into()),
                url: Some("https://mcp.linear.app/mcp".into()),
            }]
        );
        assert_eq!(access.connection_names(), vec!["linear"]);
    }

    #[tokio::test]
    async fn reports_no_interactive_authorization_for_an_unauthenticated_connection() {
        let access =
            RegistryAccess::new(Arc::new(ConnectionRegistry::new(vec![openapi("vercel")])));
        assert!(access.start_authorization("vercel").await.is_none());
        assert!(
            access
                .complete_pending_authorization("vercel")
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn lists_the_tools_of_an_openapi_connection() {
        let access =
            RegistryAccess::new(Arc::new(ConnectionRegistry::new(vec![openapi("vercel")])));
        let metadata = access.tool_metadata("vercel").await.expect("metadata");
        assert!(metadata.is_empty());
    }

    #[tokio::test]
    async fn surfaces_an_unregistered_connection() {
        let access = RegistryAccess::new(Arc::new(ConnectionRegistry::new(vec![])));
        let error = access.tool_metadata("missing").await.expect_err("rejected");
        assert!(error.to_string().contains("is not registered"), "{error}");
    }

    #[test]
    fn installs_itself_under_the_framework_tool_key() {
        let mut ctx = ContextContainer::new();
        install_connection_registry(
            &mut ctx,
            Arc::new(ConnectionRegistry::new(vec![mcp("linear")])),
        );
        let access = ctx
            .get(&adam_tools::connections::CONNECTION_REGISTRY_KEY)
            .expect("installed");
        assert_eq!(access.connection_names(), vec!["linear"]);
    }
    #[tokio::test]
    async fn rejects_a_changed_pending_instance_even_without_an_interactive_strategy() {
        use adam_harness::authorization::{
            NamedAuthorizationResult, PENDING_AUTHORIZATION_RESULT_KEY, get_authorization_results,
        };
        let access = RegistryAccess::new(Arc::new(ConnectionRegistry::new(vec![mcp("linear")])));
        let ctx = adam_context::share(ContextContainer::new());
        let result:NamedAuthorizationResult=serde_json::from_value(json!({"name":"linear","instanceId":"connection:old","callback":{"params":{"code":"synthetic"},"method":"GET"},"hookUrl":"https://agent.test/callback"})).unwrap();
        ctx.lock()
            .set(&PENDING_AUTHORIZATION_RESULT_KEY, vec![result.clone()]);
        adam_context::scoped(ctx, async {
            let error = access
                .complete_pending_authorization("linear")
                .await
                .expect_err("changed pending instance must fail before lookup/execution");
            assert!(
                error
                    .to_string()
                    .contains("changed while sign-in was pending")
            );
            assert_eq!(
                get_authorization_results(),
                vec![result],
                "a mismatched attempt remains unconsumed"
            );
            assert!(
                !access
                    .complete_pending_authorization("unrelated")
                    .await
                    .unwrap()
            );
        })
        .await;
    }
}
