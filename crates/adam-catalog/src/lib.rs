//! Shared identity for adam integrations (`packages/eve-catalog`).
//!
//! This crate is the single source of truth for *which* integrations exist and how a connection is
//! wired (transport + model-facing description). Surface-specific concerns (auth specs the
//! scaffolder emits, gallery presentation) live with their consumer, keyed by slug.
//!
//! The data lives in `catalog.toml`, embedded at build time and validated on first access.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde::{Deserialize, Serialize};

/// Surface an integration targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IntegrationKind {
    Channel,
    Connection,
    Extension,
    Instrumentation,
    Memory,
}

/// Wire protocol a connection speaks at runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionProtocol {
    Mcp,
    OpenApi,
}

/// MCP transport: a single server URL, with optional static headers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpTransport {
    pub url: String,
    /// Static, non-secret headers sent on every request (literal values).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

/// OpenAPI transport: a spec document plus the API base URL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenApiTransport {
    pub spec: String,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

/// Transport + description identity for a connection; protocols are derived.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionIdentity {
    /// Model-facing description written into the generated definition.
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<McpTransport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openapi: Option<OpenApiTransport>,
}

impl ConnectionIdentity {
    /// Protocols this connection speaks, derived from its declared transports.
    pub fn protocols(&self) -> Vec<ConnectionProtocol> {
        let mut protocols = Vec::new();
        if self.mcp.is_some() {
            protocols.push(ConnectionProtocol::Mcp);
        }
        if self.openapi.is_some() {
            protocols.push(ConnectionProtocol::OpenApi);
        }
        protocols
    }
}

/// Which surfaces an integration is available on today.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrationSurfaces {
    /// The interactive setup flow can provision and scaffold this integration.
    pub scaffoldable: bool,
    /// Available as an `adam add` registry item.
    pub registry: bool,
    /// Listed in the docs integrations gallery.
    pub gallery: bool,
}

/// Canonical identity for one integration, shared across every surface.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrationEntry {
    /// Filename + lookup key + runtime name (e.g. `linear`).
    pub slug: String,
    /// Human label (e.g. `Linear`).
    pub name: String,
    pub kind: IntegrationKind,
    /// One-line summary; reused by gallery cards and CLI hints.
    pub tagline: String,
    pub surfaces: IntegrationSurfaces,
    /// Present only for `kind = "connection"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<ConnectionIdentity>,
}

#[derive(Debug, Deserialize)]
struct CatalogFile {
    integration: Vec<IntegrationEntry>,
}

/// The loaded catalog, in display order.
#[derive(Debug)]
pub struct Catalog {
    entries: Vec<IntegrationEntry>,
    by_slug: BTreeMap<String, usize>,
}

impl Catalog {
    /// Parses and validates a catalog document (unique slugs, well-formed slugs, connection data
    /// only on connection entries).
    pub fn parse(document: &str) -> Result<Self, String> {
        let file: CatalogFile =
            toml::from_str(document).map_err(|e| format!("invalid catalog: {e}"))?;
        let mut by_slug = BTreeMap::new();
        for (index, entry) in file.integration.iter().enumerate() {
            if !is_valid_slug(&entry.slug) {
                return Err(format!("invalid integration slug: {:?}", entry.slug));
            }
            if by_slug.insert(entry.slug.clone(), index).is_some() {
                return Err(format!("duplicate integration slug: {:?}", entry.slug));
            }
            if entry.connection.is_some() && entry.kind != IntegrationKind::Connection {
                return Err(format!(
                    "integration {:?} carries connection data but is not a connection",
                    entry.slug
                ));
            }
            if entry.kind == IntegrationKind::Connection && entry.connection.is_none() {
                return Err(format!(
                    "connection {:?} is missing its connection identity",
                    entry.slug
                ));
            }
        }
        Ok(Self {
            entries: file.integration,
            by_slug,
        })
    }

    pub fn entries(&self) -> &[IntegrationEntry] {
        &self.entries
    }

    /// Returns the catalog entry for a slug, or `None` when not catalogued.
    pub fn get(&self, slug: &str) -> Option<&IntegrationEntry> {
        self.by_slug.get(slug).map(|index| &self.entries[*index])
    }

    /// All entries of a kind, in catalog order.
    pub fn by_kind(&self, kind: IntegrationKind) -> impl Iterator<Item = &IntegrationEntry> {
        self.entries.iter().filter(move |entry| entry.kind == kind)
    }

    pub fn connections(&self) -> impl Iterator<Item = &IntegrationEntry> {
        self.by_kind(IntegrationKind::Connection)
    }
    pub fn channels(&self) -> impl Iterator<Item = &IntegrationEntry> {
        self.by_kind(IntegrationKind::Channel)
    }
    pub fn extensions(&self) -> impl Iterator<Item = &IntegrationEntry> {
        self.by_kind(IntegrationKind::Extension)
    }
    pub fn instrumentation(&self) -> impl Iterator<Item = &IntegrationEntry> {
        self.by_kind(IntegrationKind::Instrumentation)
    }
    pub fn memory(&self) -> impl Iterator<Item = &IntegrationEntry> {
        self.by_kind(IntegrationKind::Memory)
    }
}

fn is_valid_slug(slug: &str) -> bool {
    let bytes = slug.as_bytes();
    !bytes.is_empty()
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        && slug.len() <= 64
}

/// The embedded catalog document.
pub const CATALOG_TOML: &str = include_str!("../catalog.toml");

static CATALOG: LazyLock<Catalog> =
    LazyLock::new(|| Catalog::parse(CATALOG_TOML).expect("embedded catalog is valid"));

/// The canonical set of adam integrations.
pub fn catalog() -> &'static Catalog {
    &CATALOG
}

/// Returns the catalog entry for a slug (`getIntegrationEntry`).
pub fn get_integration_entry(slug: &str) -> Option<&'static IntegrationEntry> {
    catalog().get(slug)
}

/// Protocols a connection speaks (`connectionProtocols`).
pub fn connection_protocols(connection: &ConnectionIdentity) -> Vec<ConnectionProtocol> {
    connection.protocols()
}

#[cfg(test)]
mod index_eve_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_catalog_loads_and_indexes() {
        let catalog = catalog();
        assert!(catalog.entries().len() > 80);
        let linear = catalog.get("linear").unwrap();
        assert_eq!(linear.kind, IntegrationKind::Connection);
        assert_eq!(
            linear.connection.as_ref().unwrap().protocols(),
            vec![ConnectionProtocol::Mcp]
        );
        let notion = catalog.get("notion").unwrap().connection.as_ref().unwrap();
        assert_eq!(
            notion.protocols(),
            vec![ConnectionProtocol::Mcp, ConnectionProtocol::OpenApi]
        );
        assert_eq!(
            notion
                .openapi
                .as_ref()
                .unwrap()
                .headers
                .get("Notion-Version")
                .map(String::as_str),
            Some("2022-06-28")
        );
        assert_eq!(catalog.entries()[0].slug, "slack");
        assert!(catalog.get("nope").is_none());
        assert!(catalog.instrumentation().any(|e| e.slug == "jaeger"));
        assert!(catalog.memory().any(|e| e.slug == "file"));
    }

    /// Entry-for-entry parity with `packages/eve-catalog/src/index.ts`'s `INTEGRATIONS` array:
    /// same total (93) and the same per-kind counts (28 channels, 45 connections, 8 extensions,
    /// 8 instrumentation providers, 4 memory providers), verified by diffing the two sources
    /// slug-by-slug when this catalog was transcribed. A count drifting here means an eve
    /// integration was added, removed, or reclassified upstream without a matching catalog.toml
    /// update.
    #[test]
    fn matches_eve_catalog_counts_per_kind() {
        let catalog = catalog();
        assert_eq!(catalog.entries().len(), 93, "total integration count");
        assert_eq!(catalog.channels().count(), 28, "channel count");
        assert_eq!(catalog.connections().count(), 45, "connection count");
        assert_eq!(catalog.extensions().count(), 8, "extension count");
        assert_eq!(
            catalog.instrumentation().count(),
            8,
            "instrumentation count"
        );
        assert_eq!(catalog.memory().count(), 4, "memory count");
        assert_eq!(
            catalog.channels().count()
                + catalog.connections().count()
                + catalog.extensions().count()
                + catalog.instrumentation().count()
                + catalog.memory().count(),
            catalog.entries().len(),
            "every entry belongs to exactly one of the five kinds"
        );
    }

    /// A handful of specific eve integrations, spot-checked by kind, so a slug typo or a
    /// dropped entry fails loudly even if the aggregate counts above happen to still add up.
    #[test]
    fn known_slugs_resolve_with_expected_kind() {
        let catalog = catalog();
        let expect = [
            ("slack", IntegrationKind::Channel),
            ("discord", IntegrationKind::Channel),
            ("github", IntegrationKind::Channel),
            ("eve", IntegrationKind::Channel),
            ("linear", IntegrationKind::Connection),
            ("notion", IntegrationKind::Connection),
            ("jaeger", IntegrationKind::Instrumentation),
            ("sentry-instrumentation", IntegrationKind::Instrumentation),
            ("datadog-instrumentation", IntegrationKind::Instrumentation),
            ("file", IntegrationKind::Memory),
            ("github-tools", IntegrationKind::Extension),
        ];
        for (slug, kind) in expect {
            let entry = catalog
                .get(slug)
                .unwrap_or_else(|| panic!("expected catalog entry {slug:?}"));
            assert_eq!(entry.kind, kind, "{slug} kind");
        }
    }

    #[test]
    fn rejects_duplicate_or_malformed_slugs() {
        let dup = "[[integration]]\nslug = \"a\"\nname = \"A\"\nkind = \"channel\"\ntagline = \"t\"\nsurfaces = { scaffoldable = false, registry = false, gallery = false }\n\n[[integration]]\nslug = \"a\"\nname = \"A\"\nkind = \"channel\"\ntagline = \"t\"\nsurfaces = { scaffoldable = false, registry = false, gallery = false }\n";
        assert!(Catalog::parse(dup).unwrap_err().contains("duplicate"));
        let bad = "[[integration]]\nslug = \"Bad Slug\"\nname = \"A\"\nkind = \"channel\"\ntagline = \"t\"\nsurfaces = { scaffoldable = false, registry = false, gallery = false }\n";
        assert!(
            Catalog::parse(bad)
                .unwrap_err()
                .contains("invalid integration slug")
        );
    }
}
