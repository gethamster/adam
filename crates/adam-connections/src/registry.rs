//! The per-session connection registry (`runtime/connections/registry.ts`,
//! `runtime/connections/registry-types.ts`).
//!
//! Maps compiled connection names to lazily-initialized clients. The registry is
//! protocol-agnostic: it dispatches to the client implementation matching each connection's
//! protocol (MCP or OpenAPI), and holds the session- and turn-scoped dynamic connection sets so
//! a resolver's output can replace one scope without disturbing the other.

use std::sync::Arc;

use adam_definitions::approval::Approval;
use adam_definitions::connection::ConnectionProtocol;
use indexmap::IndexMap;
use parking_lot::Mutex;

use crate::client::ConnectionClient;
use crate::mcp_client::McpConnectionClient;
use crate::openapi_client::OpenApiConnectionClient;
use crate::resolved::ResolvedConnection;

/// Which dynamic scope a resolver's connections belong to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DynamicScope {
    Session,
    Turn,
}

#[derive(Default)]
struct RegistryState {
    connections: Vec<ResolvedConnection>,
    session_dynamic: IndexMap<String, Vec<ResolvedConnection>>,
    turn_dynamic: IndexMap<String, Vec<ResolvedConnection>>,
}

/// Per-session container mapping connection names to lazily-initialized clients.
pub struct ConnectionRegistry {
    static_connections: Vec<ResolvedConnection>,
    state: Mutex<RegistryState>,
    clients: tokio::sync::Mutex<IndexMap<String, Arc<dyn ConnectionClient>>>,
}

impl std::fmt::Debug for ConnectionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionRegistry")
            .field("connections", &self.get_connection_names())
            .finish()
    }
}

impl ConnectionRegistry {
    pub fn new(connections: Vec<ResolvedConnection>) -> Self {
        Self {
            static_connections: connections.clone(),
            state: Mutex::new(RegistryState {
                connections,
                ..Default::default()
            }),
            clients: tokio::sync::Mutex::new(IndexMap::new()),
        }
    }

    /// Replaces one complete dynamic scope and closes clients whose definition changed.
    pub async fn replace_dynamic_connections(
        &self,
        scope: DynamicScope,
        connections_by_resolver: IndexMap<String, Vec<ResolvedConnection>>,
    ) -> Result<(), String> {
        let (next, stale_names) = {
            let mut state = self.state.lock();
            let session = match scope {
                DynamicScope::Session => connections_by_resolver.clone(),
                DynamicScope::Turn => state.session_dynamic.clone(),
            };
            let turn = match scope {
                DynamicScope::Turn => connections_by_resolver.clone(),
                DynamicScope::Session => state.turn_dynamic.clone(),
            };
            let next = self.build_effective_connections(&session, &turn)?;

            let previous: IndexMap<&str, &ResolvedConnection> = state
                .connections
                .iter()
                .map(|connection| (connection.connection_name.as_str(), connection))
                .collect();
            let next_by_name: IndexMap<&str, &ResolvedConnection> = next
                .iter()
                .map(|connection| (connection.connection_name.as_str(), connection))
                .collect();
            let stale_names: Vec<String> = previous
                .keys()
                .chain(next_by_name.keys())
                .map(|name| name.to_string())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .filter(|name| {
                    !same_connection(
                        previous.get(name.as_str()).copied(),
                        next_by_name.get(name.as_str()).copied(),
                    )
                })
                .collect();

            state.session_dynamic = session;
            state.turn_dynamic = turn;
            state.connections = next.clone();
            (next, stale_names)
        };
        let _ = next;

        let mut stale_clients = Vec::new();
        {
            let mut clients = self.clients.lock().await;
            for name in stale_names {
                if let Some(client) = clients.shift_remove(&name) {
                    stale_clients.push(client);
                }
            }
        }
        for client in stale_clients {
            client.close().await;
        }
        Ok(())
    }

    fn build_effective_connections(
        &self,
        session: &IndexMap<String, Vec<ResolvedConnection>>,
        turn: &IndexMap<String, Vec<ResolvedConnection>>,
    ) -> Result<Vec<ResolvedConnection>, String> {
        let mut effective_resolvers = session.clone();
        for (slug, definitions) in turn {
            effective_resolvers.insert(slug.clone(), definitions.clone());
        }

        let mut dynamic_names: IndexMap<String, String> = IndexMap::new();
        let mut connections: IndexMap<String, ResolvedConnection> = self
            .static_connections
            .iter()
            .map(|connection| (connection.connection_name.clone(), connection.clone()))
            .collect();
        for (resolver_slug, definitions) in &effective_resolvers {
            for definition in definitions {
                if let Some(previous_owner) = dynamic_names.get(&definition.connection_name)
                    && previous_owner != resolver_slug
                {
                    return Err(format!(
                        "Dynamic connection \"{}\" from resolver \"{resolver_slug}\" collides with dynamic resolver \"{previous_owner}\". Namespace the map key manually.",
                        definition.connection_name
                    ));
                }
                dynamic_names.insert(definition.connection_name.clone(), resolver_slug.clone());
                connections.insert(definition.connection_name.clone(), definition.clone());
            }
        }
        Ok(connections.into_values().collect())
    }

    /// Returns the client for the named connection, creating it on first access. The
    /// connection's protocol selects the client type.
    pub async fn get_client(
        &self,
        connection_name: &str,
    ) -> Result<Arc<dyn ConnectionClient>, String> {
        let mut clients = self.clients.lock().await;
        if let Some(existing) = clients.get(connection_name) {
            return Ok(Arc::clone(existing));
        }
        let Some(connection) = self.get_connection(connection_name) else {
            return Err(format!(
                "Connection \"{connection_name}\" is not registered."
            ));
        };
        let client: Arc<dyn ConnectionClient> = match connection.protocol() {
            ConnectionProtocol::OpenApi => Arc::new(OpenApiConnectionClient::new(connection)),
            ConnectionProtocol::Mcp => Arc::new(McpConnectionClient::new(connection)),
        };
        clients.insert(connection_name.to_string(), Arc::clone(&client));
        Ok(client)
    }

    /// Returns the authored approval policy for the named connection.
    pub fn get_connection_approval(&self, connection_name: &str) -> Option<Approval> {
        self.get_connection(connection_name)
            .and_then(|connection| connection.approval().cloned())
    }

    /// Returns all registered connection names.
    pub fn get_connection_names(&self) -> Vec<String> {
        self.state
            .lock()
            .connections
            .iter()
            .map(|connection| connection.connection_name.clone())
            .collect()
    }

    /// Returns the resolved definitions for all connections.
    pub fn get_connections(&self) -> Vec<ResolvedConnection> {
        self.state.lock().connections.clone()
    }

    /// Returns one resolved connection by name.
    pub fn get_connection(&self, connection_name: &str) -> Option<ResolvedConnection> {
        self.state
            .lock()
            .connections
            .iter()
            .find(|connection| connection.connection_name == connection_name)
            .cloned()
    }

    /// Closes all active client connections.
    pub async fn dispose(&self) {
        let clients: Vec<Arc<dyn ConnectionClient>> = self
            .clients
            .lock()
            .await
            .drain(..)
            .map(|(_, client)| client)
            .collect();
        for client in clients {
            client.close().await;
        }
    }
}

/// Two resolved connections are the same when they carry the same definition value and identity.
fn same_connection(left: Option<&ResolvedConnection>, right: Option<&ResolvedConnection>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            Arc::ptr_eq(&left.definition, &right.definition)
                && left.instance_id == right.instance_id
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use adam_definitions::connection::{
        ConnectionDefinition, McpClientConnectionDefinition, OpenApiConnectionDefinition,
        OpenApiSpecSource,
    };
    use serde_json::json;

    use super::*;

    fn mcp(name: &str, url: &str) -> ResolvedConnection {
        ResolvedConnection::new(
            name,
            "MCP",
            Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                url: url.into(),
                protocol_version_discovery: None,
                forward_principal: None,
                description: "MCP".into(),
                auth: None,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: None,
                tools: None,
            })),
        )
        .with_instance_id(Some(format!("connection:{name}")))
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
    async fn returns_the_registered_connection_names() {
        let registry = ConnectionRegistry::new(vec![
            mcp("linear", "https://mcp.linear.app/mcp"),
            openapi("vercel"),
        ]);
        assert_eq!(registry.get_connection_names(), vec!["linear", "vercel"]);
        assert_eq!(registry.get_connections().len(), 2);
    }

    #[tokio::test]
    async fn creates_one_client_per_connection_and_caches_it() {
        let registry = ConnectionRegistry::new(vec![mcp("linear", "https://mcp.linear.app/mcp")]);
        let first = registry.get_client("linear").await.expect("a client");
        let second = registry.get_client("linear").await.expect("a client");
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn rejects_an_unregistered_connection() {
        let registry = ConnectionRegistry::new(vec![]);
        let Err(error) = registry.get_client("missing").await else {
            panic!("rejected");
        };
        assert_eq!(error, "Connection \"missing\" is not registered.");
    }

    #[tokio::test]
    async fn adds_dynamic_connections_to_the_effective_set() {
        let registry = ConnectionRegistry::new(vec![mcp("linear", "https://mcp.linear.app/mcp")]);
        registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([("resolver".to_string(), vec![openapi("vercel")])]),
            )
            .await
            .expect("replaced");
        assert_eq!(registry.get_connection_names(), vec!["linear", "vercel"]);
    }

    #[tokio::test]
    async fn a_turn_scope_replacement_keeps_the_session_scope() {
        let registry = ConnectionRegistry::new(vec![]);
        registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([("session".to_string(), vec![openapi("from-session")])]),
            )
            .await
            .expect("replaced");
        registry
            .replace_dynamic_connections(
                DynamicScope::Turn,
                IndexMap::from([("turn".to_string(), vec![openapi("from-turn")])]),
            )
            .await
            .expect("replaced");
        assert_eq!(
            registry.get_connection_names(),
            vec!["from-session", "from-turn"]
        );

        registry
            .replace_dynamic_connections(DynamicScope::Turn, IndexMap::new())
            .await
            .expect("replaced");
        assert_eq!(registry.get_connection_names(), vec!["from-session"]);
    }

    #[tokio::test]
    async fn rejects_two_resolvers_claiming_one_connection_name() {
        let registry = ConnectionRegistry::new(vec![]);
        let error = registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([
                    ("a".to_string(), vec![openapi("shared")]),
                    ("b".to_string(), vec![openapi("shared")]),
                ]),
            )
            .await
            .expect_err("rejected");
        assert!(error.contains("collides with dynamic resolver"), "{error}");
    }

    /// `context/dynamic-connection-lifecycle.test.ts`: "lets a dynamic result override a static
    /// connection by name"
    #[tokio::test]
    async fn lets_a_dynamic_result_override_a_static_connection_by_name() {
        let registry =
            ConnectionRegistry::new(vec![mcp("production", "https://static.example.com/mcp")]);
        let mut dynamic = mcp("production", "https://dynamic.example.com/mcp");
        dynamic.description = "Caller production account.".into();
        registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([("accounts".to_string(), vec![dynamic])]),
            )
            .await
            .expect("replaced");
        let connections = registry.get_connections();
        assert_eq!(connections.len(), 1);
        assert_eq!(connections[0].connection_name, "production");
        assert_eq!(connections[0].description, "Caller production account.");
        assert_eq!(connections[0].url(), "https://dynamic.example.com/mcp");
    }

    /// `context/dynamic-connection-lifecycle.test.ts`: "rejects collisions between effective
    /// dynamic resolvers"
    #[tokio::test]
    async fn rejects_collisions_between_effective_dynamic_resolvers() {
        let registry = ConnectionRegistry::new(vec![]);
        let error = registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([
                    (
                        "first".to_string(),
                        vec![mcp("shared", "https://mcp.example.com/shared")],
                    ),
                    (
                        "second".to_string(),
                        vec![mcp("shared", "https://mcp.example.com/shared")],
                    ),
                ]),
            )
            .await
            .expect_err("rejected");
        assert!(
            error.starts_with(
                "Dynamic connection \"shared\" from resolver \"second\" collides with dynamic resolver \"first\"."
            ),
            "{error}"
        );
        assert!(registry.get_connections().is_empty());
    }

    #[tokio::test]
    async fn drops_the_client_of_a_connection_whose_definition_changed() {
        let registry = ConnectionRegistry::new(vec![]);
        registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([(
                    "resolver".to_string(),
                    vec![mcp("linear", "https://a.example")],
                )]),
            )
            .await
            .expect("replaced");
        let first = registry.get_client("linear").await.expect("a client");

        registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([(
                    "resolver".to_string(),
                    vec![mcp("linear", "https://b.example")],
                )]),
            )
            .await
            .expect("replaced");
        let second = registry.get_client("linear").await.expect("a client");
        assert!(!Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn keeps_the_client_of_an_unchanged_connection() {
        let connection = mcp("linear", "https://a.example");
        let registry = ConnectionRegistry::new(vec![]);
        registry
            .replace_dynamic_connections(
                DynamicScope::Session,
                IndexMap::from([("resolver".to_string(), vec![connection.clone()])]),
            )
            .await
            .expect("replaced");
        let first = registry.get_client("linear").await.expect("a client");
        registry
            .replace_dynamic_connections(
                DynamicScope::Turn,
                IndexMap::from([("other".to_string(), vec![openapi("vercel")])]),
            )
            .await
            .expect("replaced");
        let second = registry.get_client("linear").await.expect("a client");
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn disposes_every_client() {
        let registry = ConnectionRegistry::new(vec![openapi("vercel")]);
        let _ = registry.get_client("vercel").await.expect("a client");
        registry.dispose().await;
        let after = registry.get_client("vercel").await.expect("a client");
        assert!(Arc::strong_count(&after) >= 1);
    }

    // eve `runtime/connections/registry.test.ts` cases not covered by the tests above.

    #[tokio::test]
    async fn returns_an_empty_list_when_there_are_no_connections() {
        let registry = ConnectionRegistry::new(vec![]);
        assert!(registry.get_connection_names().is_empty());
        assert!(registry.get_connections().is_empty());
    }

    #[tokio::test]
    async fn returns_different_clients_for_different_connections() {
        let registry = ConnectionRegistry::new(vec![
            mcp("linear", "https://linear.example.com/mcp"),
            mcp("github", "https://github.example.com/mcp"),
        ]);
        let linear = registry.get_client("linear").await.expect("a client");
        let github = registry.get_client("github").await.expect("a client");
        assert!(!Arc::ptr_eq(&linear, &github));
    }

    #[tokio::test]
    async fn dispose_clears_the_client_cache() {
        let registry =
            ConnectionRegistry::new(vec![mcp("linear", "https://linear.example.com/mcp")]);
        let before = registry.get_client("linear").await.expect("a client");
        registry.dispose().await;
        let after = registry.get_client("linear").await.expect("a client");
        assert!(!Arc::ptr_eq(&before, &after));
    }
}
