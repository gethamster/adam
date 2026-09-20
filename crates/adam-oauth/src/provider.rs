//! Provider defaults sourced from `adam-catalog`.
//!
//! The catalog is adam's single source of truth for which integrations exist and how each
//! connection is wired. The broker uses it to turn a connection slug into the resource URL it
//! runs RFC 9728 discovery against, and into the display name shown on the sign-in challenge.

use adam_catalog::{IntegrationEntry, IntegrationKind};

/// What the broker can derive about a provider before touching the network.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProviderDefaults {
    /// Catalog slug (`linear`, `notion`, ...).
    pub slug: String,
    /// Human label shown on the sign-in challenge.
    pub display_name: String,
    /// The protected resource discovery starts from: the MCP endpoint, else the API base URL.
    pub resource: Option<String>,
    /// Scopes to request when the authorization server advertises none.
    pub scopes: Vec<String>,
}

/// Looks up the defaults for a catalog connection slug.
pub fn provider_defaults(slug: &str) -> Option<ProviderDefaults> {
    let entry = adam_catalog::get_integration_entry(slug)?;
    if entry.kind != IntegrationKind::Connection {
        return None;
    }
    Some(defaults_for(entry))
}

/// Projects one catalog entry into broker defaults.
pub fn defaults_for(entry: &IntegrationEntry) -> ProviderDefaults {
    let connection = entry.connection.as_ref();
    ProviderDefaults {
        slug: entry.slug.clone(),
        display_name: entry.name.clone(),
        resource: connection.and_then(|connection| {
            connection
                .mcp
                .as_ref()
                .map(|mcp| mcp.url.clone())
                .or_else(|| connection.openapi.as_ref().map(|api| api.base_url.clone()))
        }),
        scopes: Vec::new(),
    }
}

/// The defaults for every catalog connection, in display order.
pub fn connection_defaults() -> Vec<ProviderDefaults> {
    adam_catalog::catalog()
        .connections()
        .map(defaults_for)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_catalog_connection_has_defaults() {
        let defaults = connection_defaults();
        assert!(!defaults.is_empty());
        for entry in &defaults {
            assert!(!entry.slug.is_empty());
            assert!(!entry.display_name.is_empty());
        }
    }

    #[test]
    fn derives_the_resource_from_the_declared_transport() {
        for entry in connection_defaults() {
            let catalog_entry =
                adam_catalog::get_integration_entry(&entry.slug).expect("a catalog entry");
            let connection = catalog_entry.connection.as_ref().expect("a connection");
            let expected = connection
                .mcp
                .as_ref()
                .map(|mcp| mcp.url.clone())
                .or_else(|| connection.openapi.as_ref().map(|api| api.base_url.clone()));
            assert_eq!(entry.resource, expected, "{}", entry.slug);
        }
    }

    #[test]
    fn returns_none_for_a_non_connection_or_unknown_slug() {
        assert_eq!(provider_defaults("definitely-not-a-slug"), None);
        let channel = adam_catalog::catalog()
            .channels()
            .next()
            .expect("a channel entry");
        assert_eq!(provider_defaults(&channel.slug), None);
    }

    #[test]
    fn looks_up_one_connection_by_slug() {
        let first = adam_catalog::catalog()
            .connections()
            .next()
            .expect("a connection entry");
        let defaults = provider_defaults(&first.slug).expect("defaults");
        assert_eq!(defaults.display_name, first.name);
    }
}
