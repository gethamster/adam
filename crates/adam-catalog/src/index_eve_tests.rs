//! 1:1 port of `packages/eve-catalog/src/index.test.ts` ("integration catalog").
//!
//! eve's `INTEGRATIONS`, `channelEntries()`, `getIntegrationEntry` and `connectionProtocols` map to
//! [`catalog`]'s entries, the per-kind iterators, [`get_integration_entry`] and
//! [`connection_protocols`]. No case is adapted.

use std::collections::HashSet;

use super::*;

fn entry(slug: &str) -> &'static IntegrationEntry {
    get_integration_entry(slug).unwrap_or_else(|| panic!("expected catalog entry {slug:?}"))
}

fn mcp_url(slug: &str) -> &'static str {
    &entry(slug)
        .connection
        .as_ref()
        .unwrap()
        .mcp
        .as_ref()
        .unwrap()
        .url
}

fn assert_kind_without_connection(slug: &str, kind: IntegrationKind) {
    assert_eq!(
        get_integration_entry(slug).map(|e| e.kind),
        Some(kind),
        "{slug} kind"
    );
    assert!(entry(slug).connection.is_none(), "{slug} connection");
}

#[test]
fn has_unique_slugs() {
    let slugs: Vec<&str> = catalog()
        .entries()
        .iter()
        .map(|e| e.slug.as_str())
        .collect();
    assert_eq!(slugs.iter().collect::<HashSet<_>>().len(), slugs.len());
}

#[test]
fn partitions_cleanly_into_every_integration_kind() {
    let c = catalog();
    assert_eq!(
        c.channels().count()
            + c.connections().count()
            + c.extensions().count()
            + c.instrumentation().count()
            + c.memory().count(),
        c.entries().len()
    );
}

#[test]
fn makes_every_scaffoldable_integration_available_through_the_registry() {
    for entry in catalog()
        .entries()
        .iter()
        .filter(|e| e.surfaces.scaffoldable)
    {
        assert!(entry.surfaces.registry, "{}", entry.slug);
    }
}

#[test]
fn gives_every_connection_a_transport_and_description() {
    for entry in catalog().connections() {
        let connection = entry.connection.as_ref().expect("connection identity");
        assert!(!connection.description.is_empty(), "{}", entry.slug);
        assert!(
            !connection_protocols(connection).is_empty(),
            "{}",
            entry.slug
        );
    }
}

#[test]
fn catalogs_neon_with_its_official_mcp_endpoint() {
    let neon = entry("neon");
    assert_eq!(neon.name, "Neon");
    assert_eq!(neon.kind, IntegrationKind::Connection);
    assert_eq!(
        neon.surfaces,
        IntegrationSurfaces {
            scaffoldable: false,
            registry: true,
            gallery: true
        }
    );
    let connection = neon.connection.as_ref().unwrap();
    assert_eq!(
        connection.description,
        "Neon: manage projects, run queries, and make schema changes."
    );
    assert_eq!(
        connection.mcp.as_ref().unwrap().url,
        "https://mcp.neon.tech/mcp"
    );
}

#[test]
fn keeps_channels_free_of_connection_identity() {
    for entry in catalog().channels() {
        assert!(entry.connection.is_none(), "{}", entry.slug);
    }
}

#[test]
fn keeps_extensions_free_of_connection_identity() {
    for entry in catalog().extensions() {
        assert!(entry.connection.is_none(), "{}", entry.slug);
    }
}

#[test]
fn keeps_instrumentation_providers_free_of_connection_identity() {
    assert!(catalog().instrumentation().count() > 0);
    for entry in catalog().instrumentation() {
        assert!(entry.connection.is_none(), "{}", entry.slug);
    }
}

#[test]
fn keeps_memory_providers_free_of_connection_identity() {
    assert!(catalog().memory().count() > 0);
    for entry in catalog().memory() {
        assert!(entry.connection.is_none(), "{}", entry.slug);
    }
}

#[test]
fn looks_up_entries_by_slug() {
    assert_eq!(
        get_integration_entry("linear").map(|e| e.name.as_str()),
        Some("Linear")
    );
    assert!(get_integration_entry("nope").is_none());
}

#[test]
fn derives_protocols_from_declared_transports() {
    assert_eq!(
        connection_protocols(entry("notion").connection.as_ref().unwrap()),
        vec![ConnectionProtocol::Mcp, ConnectionProtocol::OpenApi]
    );
    assert_eq!(
        connection_protocols(entry("linear").connection.as_ref().unwrap()),
        vec![ConnectionProtocol::Mcp]
    );
}

#[test]
fn uses_vercels_streamable_http_mcp_endpoint() {
    assert_eq!(mcp_url("vercel"), "https://mcp.vercel.com");
}

#[test]
fn uses_agentcards_streamable_http_mcp_endpoint() {
    assert_eq!(entry("agentcard").tagline, "let agents buy online");
    assert_eq!(mcp_url("agentcard"), "https://mcp.agentcard.sh/mcp");
}

#[test]
fn uses_linears_streamable_http_mcp_endpoint() {
    assert_eq!(mcp_url("linear"), "https://mcp.linear.app/mcp");
}

#[test]
fn exposes_kernel_as_an_extension() {
    assert_kind_without_connection("kernel", IntegrationKind::Extension);
}

#[test]
fn exposes_browserbase_as_an_extension() {
    assert_kind_without_connection("browserbase", IntegrationKind::Extension);
}

#[test]
fn exposes_jetty_as_an_extension() {
    assert_kind_without_connection("jetty", IntegrationKind::Extension);
}

#[test]
fn exposes_upstash_agentkit_as_a_memory_provider() {
    assert_kind_without_connection("upstash-agentkit", IntegrationKind::Memory);
}

#[test]
fn exposes_kybernesis_arcana_as_a_memory_provider() {
    assert_kind_without_connection("arcana", IntegrationKind::Memory);
}

#[test]
fn exposes_hindsight_as_an_extension() {
    assert_kind_without_connection("hindsight", IntegrationKind::Extension);
}

#[test]
fn exposes_supermemory_as_a_memory_provider() {
    assert_kind_without_connection("supermemory", IntegrationKind::Memory);
}

#[test]
fn exposes_file_memory_as_a_memory_provider() {
    assert_kind_without_connection("file", IntegrationKind::Memory);
}

#[test]
fn exposes_buzz_as_a_gallery_only_channel() {
    let buzz = entry("buzz");
    assert_eq!(buzz.kind, IntegrationKind::Channel);
    assert_eq!(
        buzz.surfaces,
        IntegrationSurfaces {
            scaffoldable: false,
            registry: false,
            gallery: true
        }
    );
}

#[test]
fn exposes_mux_video_as_a_gallery_only_extension() {
    let mux = entry("mux-video");
    assert_eq!(mux.kind, IntegrationKind::Extension);
    assert_eq!(
        mux.surfaces,
        IntegrationSurfaces {
            scaffoldable: false,
            registry: false,
            gallery: true
        }
    );
}

#[test]
fn exposes_github_tools_as_an_extension_distinct_from_the_github_channel() {
    assert_eq!(entry("github").kind, IntegrationKind::Channel);
    assert_kind_without_connection("github-tools", IntegrationKind::Extension);
}

#[test]
fn uses_browser_uses_streamable_http_mcp_endpoint() {
    assert_eq!(mcp_url("browser-use"), "https://api.browser-use.com/v3/mcp");
}

#[test]
fn uses_naturals_streamable_http_mcp_endpoint() {
    assert_eq!(mcp_url("natural"), "https://mcp.natural.com/mcp");
}
