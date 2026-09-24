//! Build-time catalog of known adam connections (eve
//! `setup/scaffold/connections/catalog.ts`, tests ported from
//! `setup/scaffold/connections/catalog.test.ts`).
//!
//! Each entry drives both the `adam connections add` picker and the
//! per-entry scaffold template. Connection *identity* (slug, label,
//! transport, description) is owned by `adam_catalog`, the cross-surface
//! source of truth. This module overlays the scaffolder-only concern — the
//! auth spec to emit — and shapes the result into [`ConnectionCatalogEntry`].
//!
//! Phase 1 ships MCP-only scaffolding plus a "custom" escape hatch, same as
//! eve; OpenAPI entries can be scaffolded later by widening
//! [`SUPPORTED_PROTOCOLS`], with no command-surface change.
//!
//! eve's `"connect"` auth kind names Vercel Connect-managed OAuth; adam's
//! equivalent is the adam-oauth broker (see `SHARED.md`'s replacement rules).
//! The variant keeps eve's name — `Connect` — because it is still "the
//! platform's managed connector flow", just backed by a different broker.

use std::collections::BTreeMap;
use std::sync::LazyLock;

pub use adam_catalog::ConnectionProtocol;
use adam_catalog::{ConnectionIdentity, IntegrationKind, catalog};

/// Protocols the scaffolder can currently emit.
pub const SUPPORTED_PROTOCOLS: &[ConnectionProtocol] = &[ConnectionProtocol::Mcp];

/// Maps an outgoing request header to the environment variable that supplies
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvHeader {
    /// Header sent to the connection endpoint (e.g. `DD-API-KEY`).
    pub header: String,
    /// Environment variable that holds the value (e.g. `DD_API_KEY`).
    pub env_var: String,
}

/// How a scaffolded connection authenticates to its endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionAuthSpec {
    /// adam-oauth-broker-managed OAuth. `connector` starts as a placeholder
    /// and is rewritten to the real connector UID once provisioned (see
    /// [`connector_service_for_entry`]). `service` is the managed-connector
    /// identifier the broker provisions (e.g. `mcp.linear.app`); when absent,
    /// adam falls back to the MCP endpoint host.
    Connect {
        connector: String,
        service: Option<String>,
    },
    /// Static bearer token read from a single environment variable.
    BearerEnv { env_var: String },
    /// Static credentials passed as one or more request headers.
    Header { headers: Vec<EnvHeader> },
    /// No auth (public or locally-trusted endpoints).
    None,
}

/// Per-protocol endpoint configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpEndpoint {
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenApiEndpoint {
    pub spec: String,
    pub base_url: Option<String>,
}

/// A known connection the picker can scaffold without further input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionCatalogEntry {
    /// File name + runtime connection name (e.g. `linear`).
    pub slug: String,
    /// Human label shown in the picker (e.g. `Linear`).
    pub label: String,
    /// Protocols this service supports.
    pub protocols: Vec<ConnectionProtocol>,
    /// Description written into the generated definition.
    pub description: String,
    /// MCP endpoint, present iff `Mcp` is in `protocols`.
    pub mcp: Option<McpEndpoint>,
    /// OpenAPI endpoint, present iff `OpenApi` is in `protocols`.
    pub openapi: Option<OpenApiEndpoint>,
    /// Authentication strategy emitted into the template.
    pub auth: ConnectionAuthSpec,
}

/// Free-form connection supplied through the custom picker option.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomConnectionInput {
    pub slug: String,
    pub description: String,
    pub protocols: Vec<ConnectionProtocol>,
    pub mcp: Option<McpEndpoint>,
    pub openapi: Option<OpenApiEndpoint>,
    pub auth: Option<ConnectionAuthSpec>,
}

/// Sentinel picker value for the "Custom connection" option.
pub const CUSTOM_CONNECTION_SLUG: &str = "custom";

/// A catalog entry or a free-form custom connection: whatever
/// `update::connections::ensure_connection` scaffolds a module from. Mirrors
/// eve's `ConnectionInput = ConnectionCatalogEntry | CustomConnectionInput`
/// union (named differently here to avoid colliding with
/// [`crate::state::ConnectionInput`], the resolved-plan entry the interview
/// flow produces).
pub trait ConnectionSource {
    fn slug(&self) -> &str;
    fn description(&self) -> &str;
    fn mcp(&self) -> Option<&McpEndpoint>;
    fn openapi(&self) -> Option<&OpenApiEndpoint>;
    /// Resolves to [`ConnectionAuthSpec::None`] when unset (eve's
    /// `resolveAuth`).
    fn auth(&self) -> &ConnectionAuthSpec;
}

impl ConnectionSource for ConnectionCatalogEntry {
    fn slug(&self) -> &str {
        &self.slug
    }
    fn description(&self) -> &str {
        &self.description
    }
    fn mcp(&self) -> Option<&McpEndpoint> {
        self.mcp.as_ref()
    }
    fn openapi(&self) -> Option<&OpenApiEndpoint> {
        self.openapi.as_ref()
    }
    fn auth(&self) -> &ConnectionAuthSpec {
        &self.auth
    }
}

const NONE_AUTH: ConnectionAuthSpec = ConnectionAuthSpec::None;

impl ConnectionSource for CustomConnectionInput {
    fn slug(&self) -> &str {
        &self.slug
    }
    fn description(&self) -> &str {
        &self.description
    }
    fn mcp(&self) -> Option<&McpEndpoint> {
        self.mcp.as_ref()
    }
    fn openapi(&self) -> Option<&OpenApiEndpoint> {
        self.openapi.as_ref()
    }
    fn auth(&self) -> &ConnectionAuthSpec {
        self.auth.as_ref().unwrap_or(&NONE_AUTH)
    }
}

/// Scaffolder-only auth overlay, keyed by catalog slug. Identity comes from
/// `adam_catalog`; this says how each curated connection authenticates when
/// the scaffolder emits its template. Every scaffoldable connection in the
/// catalog must have an entry here — [`build_catalog_entry`] panics
/// otherwise.
fn connection_auth_overlay() -> BTreeMap<&'static str, ConnectionAuthSpec> {
    BTreeMap::from([
        (
            "browser-use",
            ConnectionAuthSpec::Header {
                headers: vec![EnvHeader {
                    header: "x-browser-use-api-key".to_string(),
                    env_var: "BROWSER_USE_API_KEY".to_string(),
                }],
            },
        ),
        (
            "linear",
            ConnectionAuthSpec::Connect {
                connector: "linear".to_string(),
                service: Some("mcp.linear.app".to_string()),
            },
        ),
        (
            "notion",
            ConnectionAuthSpec::Connect {
                connector: "notion".to_string(),
                service: Some("mcp.notion.com".to_string()),
            },
        ),
        (
            "datadog",
            ConnectionAuthSpec::Connect {
                connector: "datadog".to_string(),
                service: Some("mcp.datadoghq.com".to_string()),
            },
        ),
        (
            "honeycomb",
            ConnectionAuthSpec::Connect {
                connector: "honeycomb".to_string(),
                service: Some("mcp.honeycomb.io".to_string()),
            },
        ),
    ])
}

fn build_catalog_entry(
    slug: &str,
    label: &str,
    identity: &ConnectionIdentity,
    overlay: &BTreeMap<&'static str, ConnectionAuthSpec>,
) -> ConnectionCatalogEntry {
    let Some(auth) = overlay.get(slug) else {
        panic!("Connection \"{slug}\" is in the catalog but has no scaffolder auth overlay.");
    };
    ConnectionCatalogEntry {
        slug: slug.to_string(),
        label: label.to_string(),
        protocols: identity.protocols(),
        description: identity.description.clone(),
        mcp: identity.mcp.as_ref().map(|mcp| McpEndpoint {
            url: mcp.url.clone(),
        }),
        openapi: identity.openapi.as_ref().map(|openapi| OpenApiEndpoint {
            spec: openapi.spec.clone(),
            base_url: Some(openapi.base_url.clone()),
        }),
        auth: auth.clone(),
    }
}

fn build_connection_catalog() -> Vec<ConnectionCatalogEntry> {
    let overlay = connection_auth_overlay();
    catalog()
        .by_kind(IntegrationKind::Connection)
        .filter(|entry| entry.surfaces.scaffoldable)
        .map(|entry| {
            let Some(connection) = entry.connection.as_ref() else {
                panic!(
                    "Catalog connection \"{}\" is missing its connection identity.",
                    entry.slug
                );
            };
            build_catalog_entry(&entry.slug, &entry.name, connection, &overlay)
        })
        .collect()
}

/// Curated connections the scaffolder knows about, in catalog order.
pub static CONNECTION_CATALOG: LazyLock<Vec<ConnectionCatalogEntry>> =
    LazyLock::new(build_connection_catalog);

/// Returns the catalog entry for a slug, or `None` when not curated.
pub fn get_catalog_entry(slug: &str) -> Option<&'static ConnectionCatalogEntry> {
    CONNECTION_CATALOG.iter().find(|entry| entry.slug == slug)
}

/// All curated connection slugs, in catalog order.
pub fn catalog_slugs() -> Vec<String> {
    CONNECTION_CATALOG
        .iter()
        .map(|entry| entry.slug.clone())
        .collect()
}

/// Effective protocols for an entry: the intersection of what the scaffolder
/// supports and what the entry declares. `None`/empty uses the full
/// supported set.
pub fn effective_protocols(declared: Option<&[ConnectionProtocol]>) -> Vec<ConnectionProtocol> {
    let declared_set = match declared {
        Some(protocols) if !protocols.is_empty() => protocols,
        _ => SUPPORTED_PROTOCOLS,
    };
    SUPPORTED_PROTOCOLS
        .iter()
        .filter(|protocol| declared_set.contains(protocol))
        .copied()
        .collect()
}

/// Connection filename charset. Must mirror the framework's discovery
/// grammar: a lowercase letter followed by lowercase letters, digits, and
/// dashes, up to 64 characters. Underscores and leading digits are rejected
/// so the scaffolder never writes a connection file `adam build` would later
/// refuse to discover.
pub fn is_valid_connection_slug(slug: &str) -> bool {
    let bytes = slug.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
}

/// The connector service identifier for a Connect-backed connection: the
/// explicit `auth.service` when set, otherwise the MCP host. `None` when
/// neither is available, in which case the connector must be provisioned out
/// of band.
pub fn connector_service_for_entry(
    mcp: Option<&McpEndpoint>,
    auth: &ConnectionAuthSpec,
) -> Option<String> {
    let ConnectionAuthSpec::Connect { service, .. } = auth else {
        return None;
    };
    service
        .clone()
        .or_else(|| mcp_service_host(mcp.map(|endpoint| endpoint.url.as_str())))
}

/// Canonical connector name attempted before offering discovery or creation.
pub fn canonical_connector_name_for_entry(auth: &ConnectionAuthSpec) -> Option<String> {
    let ConnectionAuthSpec::Connect { connector, .. } = auth else {
        return None;
    };
    let name = connector.trim();
    (!name.is_empty()).then(|| name.to_string())
}

/// Extracts the bare host from an MCP URL, or `None` when unparseable.
pub fn mcp_service_host(url: Option<&str>) -> Option<String> {
    let url = url?;
    let parsed = url::Url::parse(url).ok()?;
    parsed.host_str().map(str::to_string)
}

/// The endpoint required for a protocol, or `None` when missing.
pub enum ConnectionEndpoint {
    Mcp(McpEndpoint),
    OpenApi(OpenApiEndpoint),
}

pub fn endpoint_for_protocol(
    entry: &dyn ConnectionSource,
    protocol: ConnectionProtocol,
) -> Option<ConnectionEndpoint> {
    match protocol {
        ConnectionProtocol::Mcp => entry.mcp().cloned().map(ConnectionEndpoint::Mcp),
        ConnectionProtocol::OpenApi => entry.openapi().cloned().map(ConnectionEndpoint::OpenApi),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_entry_declares_the_endpoint_for_each_protocol_it_lists() {
        for entry in CONNECTION_CATALOG.iter() {
            for protocol in &entry.protocols {
                assert!(endpoint_for_protocol(entry, *protocol).is_some());
            }
        }
    }

    #[test]
    fn every_entry_has_a_valid_filesystem_derived_slug() {
        for entry in CONNECTION_CATALOG.iter() {
            assert!(is_valid_connection_slug(&entry.slug), "{}", entry.slug);
        }
    }

    #[test]
    fn slugs_are_unique() {
        let slugs = catalog_slugs();
        let unique: std::collections::HashSet<_> = slugs.iter().collect();
        assert_eq!(unique.len(), slugs.len());
    }

    #[test]
    fn includes_browser_use_with_static_api_key_authentication() {
        let entry = get_catalog_entry("browser-use").expect("browser-use");
        assert_eq!(
            entry.auth,
            ConnectionAuthSpec::Header {
                headers: vec![EnvHeader {
                    header: "x-browser-use-api-key".to_string(),
                    env_var: "BROWSER_USE_API_KEY".to_string(),
                }],
            }
        );
    }

    #[test]
    fn gallery_only_connections_stay_out_of_the_scaffolder_catalog() {
        let scaffoldable: Vec<_> = catalog()
            .by_kind(IntegrationKind::Connection)
            .filter(|entry| entry.surfaces.scaffoldable)
            .map(|entry| entry.slug.clone())
            .collect();
        let overlay_slugs: Vec<String> = CONNECTION_CATALOG
            .iter()
            .map(|entry| entry.slug.clone())
            .collect();
        assert_eq!(overlay_slugs, scaffoldable);
        assert!(catalog().by_kind(IntegrationKind::Connection).count() > scaffoldable.len());
    }

    #[test]
    fn every_connect_entry_resolves_a_connector_service() {
        for entry in CONNECTION_CATALOG
            .iter()
            .filter(|entry| matches!(entry.auth, ConnectionAuthSpec::Connect { .. }))
        {
            assert!(connector_service_for_entry(entry.mcp.as_ref(), &entry.auth).is_some());
            assert!(canonical_connector_name_for_entry(&entry.auth).is_some());
        }
    }

    #[test]
    fn connector_service_prefers_the_explicit_service_over_the_mcp_endpoint() {
        let auth = ConnectionAuthSpec::Connect {
            connector: "x".to_string(),
            service: Some("explicit.example".to_string()),
        };
        let mcp = McpEndpoint {
            url: "https://mcp.example.com/sse".to_string(),
        };
        assert_eq!(
            connector_service_for_entry(Some(&mcp), &auth),
            Some("explicit.example".to_string())
        );
    }

    #[test]
    fn connector_service_falls_back_to_the_mcp_host_when_no_service_is_set() {
        let auth = ConnectionAuthSpec::Connect {
            connector: "x".to_string(),
            service: None,
        };
        let mcp = McpEndpoint {
            url: "https://mcp.example.com/sse".to_string(),
        };
        assert_eq!(
            connector_service_for_entry(Some(&mcp), &auth),
            Some("mcp.example.com".to_string())
        );
    }

    #[test]
    fn connector_service_returns_none_for_non_connect_auth() {
        let auth = ConnectionAuthSpec::BearerEnv {
            env_var: "TOKEN".to_string(),
        };
        assert_eq!(connector_service_for_entry(None, &auth), None);
    }

    #[test]
    fn canonical_connector_name_uses_the_configured_connector_name() {
        let notion = get_catalog_entry("notion").expect("notion");
        assert_eq!(
            canonical_connector_name_for_entry(&notion.auth),
            Some("notion".to_string())
        );
        let auth = ConnectionAuthSpec::Connect {
            connector: "custom".to_string(),
            service: Some("mcp.example.com/mcp".to_string()),
        };
        assert_eq!(
            canonical_connector_name_for_entry(&auth),
            Some("custom".to_string())
        );
    }

    /// eve: "uses the provider's managed service identifier".
    #[test]
    fn curated_connect_services_use_the_providers_managed_service_identifier() {
        let linear = get_catalog_entry("linear").expect("linear");
        assert_eq!(
            connector_service_for_entry(linear.mcp.as_ref(), &linear.auth),
            Some("mcp.linear.app".to_string())
        );
        let notion = get_catalog_entry("notion").expect("notion");
        assert_eq!(
            connector_service_for_entry(notion.mcp.as_ref(), &notion.auth),
            Some("mcp.notion.com".to_string())
        );
        let datadog = get_catalog_entry("datadog").expect("datadog");
        assert_eq!(
            connector_service_for_entry(datadog.mcp.as_ref(), &datadog.auth),
            Some("mcp.datadoghq.com".to_string())
        );
        let honeycomb = get_catalog_entry("honeycomb").expect("honeycomb");
        assert_eq!(
            connector_service_for_entry(honeycomb.mcp.as_ref(), &honeycomb.auth),
            Some("mcp.honeycomb.io".to_string())
        );
    }

    #[test]
    fn mcp_service_host_extracts_the_host_from_a_url() {
        assert_eq!(
            mcp_service_host(Some("https://mcp.linear.app/mcp")),
            Some("mcp.linear.app".to_string())
        );
    }

    /// eve: "returns undefined for missing or unparseable input".
    #[test]
    fn mcp_service_host_returns_none_for_missing_or_unparseable_input() {
        assert_eq!(mcp_service_host(None), None);
        assert_eq!(mcp_service_host(Some("not a url")), None);
    }

    #[test]
    fn get_catalog_entry_resolves_a_known_slug() {
        assert_eq!(
            get_catalog_entry("linear").map(|entry| entry.label.as_str()),
            Some("Linear")
        );
    }

    /// eve: "returns undefined for an unknown slug".
    #[test]
    fn get_catalog_entry_returns_none_for_an_unknown_slug() {
        assert!(get_catalog_entry("nope").is_none());
    }

    #[test]
    fn effective_protocols_intersects_declared_with_supported() {
        assert_eq!(
            effective_protocols(Some(&[ConnectionProtocol::Mcp])),
            vec![ConnectionProtocol::Mcp]
        );
        assert_eq!(
            effective_protocols(Some(&[ConnectionProtocol::OpenApi])),
            Vec::<ConnectionProtocol>::new()
        );
        assert_eq!(
            effective_protocols(Some(&[
                ConnectionProtocol::Mcp,
                ConnectionProtocol::OpenApi
            ])),
            SUPPORTED_PROTOCOLS.to_vec()
        );
    }

    #[test]
    fn effective_protocols_falls_back_to_the_supported_set_when_nothing_is_declared() {
        assert_eq!(effective_protocols(None), SUPPORTED_PROTOCOLS.to_vec());
        assert_eq!(effective_protocols(Some(&[])), SUPPORTED_PROTOCOLS.to_vec());
    }

    #[test]
    fn is_valid_connection_slug_accepts_lowercase_kebab_case_names_up_to_64_characters() {
        assert!(is_valid_connection_slug("linear"));
        assert!(is_valid_connection_slug("my-corp-2"));
        assert!(is_valid_connection_slug(&format!("a{}", "b".repeat(63))));
    }

    #[test]
    fn is_valid_connection_slug_rejects_names_the_framework_discovery_grammar_would_reject() {
        assert!(!is_valid_connection_slug(""));
        assert!(!is_valid_connection_slug("Linear"));
        assert!(!is_valid_connection_slug("-bad"));
        assert!(!is_valid_connection_slug("has space"));
        assert!(!is_valid_connection_slug("my_corp"));
        assert!(!is_valid_connection_slug("2cool"));
        assert!(!is_valid_connection_slug(&format!("a{}", "b".repeat(64))));
    }
}
