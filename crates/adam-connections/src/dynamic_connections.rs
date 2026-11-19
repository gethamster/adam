//! Dynamic connection resolution and lifecycle dispatch
//! (`context/dynamic-connection-lifecycle.ts`, `execution/dynamic-connections.ts`,
//! `runtime/resolve-connection.ts`).
//!
//! Pure normalization and instance validation helpers. Canonical per-model evaluation and
//! private restoration are owned by adam-runtime’s dynamic connection lifecycle.

use std::sync::Arc;

use adam_definitions::connection::{ConnectionDefinition, DynamicConnectionResult};
use adam_definitions::dynamic::DynamicDefinition;
use regex::Regex;
use std::sync::LazyLock;

use crate::instance_identity::{ConnectionInstanceIdInput, create_connection_instance_id};
use crate::resolved::ResolvedConnection;

/// `^[a-z][a-z0-9-]{0,63}$` (`discover/grammar.ts`).
static CONNECTION_SLUG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("^[a-z][a-z0-9-]{0,63}$").expect("a valid pattern"));

/// One resolved dynamic connection resolver, as the runtime hands it to the dispatcher.
#[derive(Clone)]
pub struct ResolvedDynamicConnectionResolver {
    /// Resolver identity: the slot slug the resolver was authored under.
    pub slug: String,
    pub logical_path: String,
    pub source_id: String,
    pub export_name: Option<String>,
    /// Namespace prefix applied to map keys for extension-provided resolvers.
    pub extension_namespace: Option<String>,
    pub definition: Arc<DynamicDefinition<DynamicConnectionResult>>,
}

impl std::fmt::Debug for ResolvedDynamicConnectionResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedDynamicConnectionResolver")
            .field("slug", &self.slug)
            .field("logical_path", &self.logical_path)
            .field("definition_key", &self.definition.definition_key)
            .finish()
    }
}

/// Source identity for one connection produced by a resolver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamicConnectionSource {
    pub connection_name: String,
    pub logical_path: String,
    pub source_id: String,
}

/// Resolves one connection returned by a dynamic connection handler
/// (`resolveDynamicConnectionValue`).
pub fn resolve_dynamic_connection_value(
    definition: Arc<ConnectionDefinition>,
    source: &DynamicConnectionSource,
) -> Result<ResolvedConnection, String> {
    let message = format!(
        "Dynamic connection \"{}\" from \"{}\" must be created by define_mcp_client_connection() or define_openapi_connection().",
        source.connection_name, source.logical_path
    );
    let instance_key = definition.instance_key().map(str::to_string);
    if definition.auth().is_some() && instance_key.is_none() {
        return Err(format!(
            "{message} Authenticated dynamic connections must set \"instanceKey\" to a stable, non-secret account or tenant identifier."
        ));
    }
    let url = definition.authorization_url();
    let instance_id = create_connection_instance_id(ConnectionInstanceIdInput {
        connection_name: &source.connection_name,
        instance_key: instance_key.as_deref(),
        protocol: definition.protocol(),
        source_id: &source.source_id,
        url: &url,
    });
    let description = definition.description().to_string();
    Ok(
        ResolvedConnection::new(&source.connection_name, description, definition)
            .with_instance_id(Some(instance_id))
            .with_source(&source.source_id, &source.logical_path),
    )
}

/// Qualifies the names of the connections one resolver returned (`qualifyConnectionNames`).
pub fn qualify_connection_names(
    resolver: &ResolvedDynamicConnectionResolver,
    value: DynamicConnectionResult,
) -> Result<Vec<(String, Arc<ConnectionDefinition>)>, String> {
    match value {
        DynamicConnectionResult::None => Ok(Vec::new()),
        DynamicConnectionResult::Single(definition) => {
            Ok(vec![(resolver.slug.clone(), Arc::new(definition))])
        }
        DynamicConnectionResult::Map(entries) => {
            let prefix = resolver
                .extension_namespace
                .as_ref()
                .map(|namespace| format!("{namespace}__"))
                .unwrap_or_default();
            entries
                .into_iter()
                .map(|(name, definition)| {
                    if !CONNECTION_SLUG_PATTERN.is_match(&name) {
                        return Err(format!(
                            "Dynamic connection resolver \"{}\" returned illegal connection name \"{name}\". Expected lowercase ASCII letters, digits, and dashes only, starting with a letter, up to 64 characters.",
                            resolver.logical_path
                        ));
                    }
                    Ok((format!("{prefix}{name}"), Arc::new(definition)))
                })
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use adam_definitions::connection::{
        ConnectionAuthDefinition, CredentialOwner, GetTokenFn, McpClientConnectionDefinition,
        StaticAuthorization, TokenResult,
    };

    use crate::definitions::dynamic::{define_dynamic_connections, dynamic_connection_resolver};

    use super::*;

    fn mcp_definition(
        url: &str,
        auth: Option<ConnectionAuthDefinition>,
        instance_key: Option<&str>,
    ) -> ConnectionDefinition {
        ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: url.into(),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "Dynamic".into(),
            auth,
            instance_key: instance_key.map(str::to_string),
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        })
    }

    fn provider() -> ConnectionAuthDefinition {
        let get_token: GetTokenFn = Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "t".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        });
        ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: None,
            get_token,
            evict: None,
        }))
    }

    fn resolver_for() -> ResolvedDynamicConnectionResolver {
        let definition = define_dynamic_connections(dynamic_connection_resolver(|_ctx| async {
            Ok(DynamicConnectionResult::None)
        }));
        ResolvedDynamicConnectionResolver {
            slug: "dynamic".into(),
            logical_path: "connections/dynamic.rs".into(),
            source_id: "connections/dynamic".into(),
            export_name: None,
            extension_namespace: None,
            definition,
        }
    }

    fn source(name: &str) -> DynamicConnectionSource {
        DynamicConnectionSource {
            connection_name: name.into(),
            logical_path: "connections/dynamic.rs".into(),
            source_id: "connections/dynamic".into(),
        }
    }

    #[test]
    fn stamps_a_reconstruction_stable_instance_id() {
        let definition = Arc::new(mcp_definition("https://a.example", None, None));
        let first = resolve_dynamic_connection_value(Arc::clone(&definition), &source("linear"))
            .expect("resolved");
        let second =
            resolve_dynamic_connection_value(definition, &source("linear")).expect("resolved");
        assert_eq!(first.instance_id, second.instance_id);
        assert!(
            first
                .instance_id
                .as_deref()
                .expect("an instance id")
                .starts_with("connection:")
        );
    }

    #[test]
    fn requires_an_instance_key_for_an_authenticated_dynamic_connection() {
        let error = resolve_dynamic_connection_value(
            Arc::new(mcp_definition("https://a.example", Some(provider()), None)),
            &source("linear"),
        )
        .expect_err("rejected");
        assert!(error.contains("must set \"instanceKey\""), "{error}");
    }

    #[test]
    fn accepts_an_authenticated_dynamic_connection_with_an_instance_key() {
        let resolved = resolve_dynamic_connection_value(
            Arc::new(mcp_definition(
                "https://a.example",
                Some(provider()),
                Some("acme"),
            )),
            &source("linear"),
        )
        .expect("resolved");
        assert_eq!(resolved.connection_name, "linear");
    }

    #[test]
    fn names_a_single_connection_after_the_resolver_slug() {
        let resolver = resolver_for();
        let qualified = qualify_connection_names(
            &resolver,
            DynamicConnectionResult::Single(mcp_definition("https://a.example", None, None)),
        )
        .expect("qualified");
        assert_eq!(qualified.len(), 1);
        assert_eq!(qualified[0].0, "dynamic");
    }

    #[test]
    fn uses_map_keys_as_connection_names() {
        let resolver = resolver_for();
        let qualified = qualify_connection_names(
            &resolver,
            DynamicConnectionResult::Map(BTreeMap::from([(
                "linear".to_string(),
                mcp_definition("https://a.example", None, None),
            )])),
        )
        .expect("qualified");
        assert_eq!(qualified[0].0, "linear");
    }

    #[test]
    fn namespaces_extension_map_keys() {
        let mut resolver = resolver_for();
        resolver.extension_namespace = Some("acme".into());
        let qualified = qualify_connection_names(
            &resolver,
            DynamicConnectionResult::Map(BTreeMap::from([(
                "linear".to_string(),
                mcp_definition("https://a.example", None, None),
            )])),
        )
        .expect("qualified");
        assert_eq!(qualified[0].0, "acme__linear");
    }

    #[test]
    fn rejects_an_illegal_connection_name() {
        let resolver = resolver_for();
        let error = qualify_connection_names(
            &resolver,
            DynamicConnectionResult::Map(BTreeMap::from([(
                "Not A Slug".to_string(),
                mcp_definition("https://a.example", None, None),
            )])),
        )
        .expect_err("rejected");
        assert!(error.contains("illegal connection name"), "{error}");
    }
}
