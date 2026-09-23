//! Port of `cli/commands/registry.ts`'s `searchRegistryCatalog`/`browseRegistryCatalog` as a plain
//! async library function over the [`crate::io::Io`] trait.
//!
//! eve's catalog listing goes through the external, unavailable `shadcn-registry` package
//! (`searchRegistries`), whose wire protocol for `@namespace`/URL-templated sources isn't visible
//! from `packages/eve/src`. adam defines its own minimal catalog protocol instead: every source
//! (the official registry, a configured `@namespace`, or an explicit `--registry <url>`) serves a
//! `registry.json` catalog document shaped like eve's `OfficialRegistryCatalogSchema`
//! (`{ items: [{ name, type?, title?, description?, meta? }] }`) at a URL derived by substituting
//! the source's item-fetch template's `{name}` placeholder with the literal `registry`. This is a
//! deliberate, documented simplification — see the crate's final report.

use std::collections::BTreeMap;

use futures::future::join_all;

use crate::address::official_registry_base;
use crate::config::RegistryConfig;
use crate::error::RegistryError;
use crate::io::Io;
use crate::metadata::{
    Implementation, RegistrySearchMetadata, parse_official_registry_search_metadata,
};

/// One discoverable item from an eve-compatible registry catalog.
#[derive(Clone, Debug, PartialEq)]
pub struct RegistryCatalogItem {
    pub address: String,
    pub name: String,
    pub title: Option<String>,
    pub item_type: Option<String>,
    pub description: Option<String>,
    pub source: String,
}

/// A non-fatal per-source failure.
#[derive(Clone, Debug, PartialEq)]
pub struct RegistryCatalogError {
    pub message: String,
    pub registry: String,
}

/// Catalog items plus non-fatal failures from the registry sources queried.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RegistryCatalogResult {
    pub items: Vec<RegistryCatalogItem>,
    pub total: usize,
    pub errors: Vec<RegistryCatalogError>,
    /// Every source that answered, in query order, with its total match count before `limit`
    /// (eve's per-source `pagination.total`, which search presentation sections report).
    pub source_totals: Vec<(String, usize)>,
    /// Official-registry search metadata (`docs`/`implementation`) by item address, merged into
    /// eve's search JSON output.
    pub metadata: BTreeMap<String, RegistrySearchMetadata>,
}

/// The catalog listing URL for one source: the official base's `registry.json`, or a configured
/// source's item-fetch template with `{name}` substituted for `registry`.
fn catalog_url(
    source: &str,
    config: &RegistryConfig,
    official_base: &str,
) -> Result<String, RegistryError> {
    if source == official_base {
        return Ok(format!("{official_base}/registry.json"));
    }
    if is_url_source(source) {
        // An explicit `--registry <url>` source: a `{name}` item template lists `registry`,
        // anything else is the catalog document itself.
        return Ok(source.replace("{name}", "registry"));
    }
    let template = config
        .registries
        .get(source)
        .map(|entry| entry.url().to_string())
        .ok_or_else(|| RegistryError::message(format!("Unknown registry source: {source}")))?;
    Ok(template.replace("{name}", "registry"))
}

fn address_for(source: &str, official_base: &str, name: &str) -> String {
    if source == official_base {
        name.to_string()
    } else if source.starts_with('@') {
        format!("{source}/{name}")
    } else if source.contains("{name}") {
        // An explicit `--registry <url>` item template: the item-fetch URL is the address.
        source.replace("{name}", name)
    } else {
        // An explicit catalog URL (`.../registry.json`): items sit beside it as `<name>.json`.
        url::Url::parse(source)
            .and_then(|base| base.join(&format!("{name}.json")))
            .map_or_else(|_| format!("{source}/{name}.json"), |url| url.to_string())
    }
}

fn is_url_source(source: &str) -> bool {
    source.starts_with("http://") || source.starts_with("https://")
}

fn parse_catalog_entries(
    source: &str,
    official_base: &str,
    document: &serde_json::Value,
) -> Vec<RegistryCatalogItem> {
    let Some(items) = document.get("items").and_then(serde_json::Value::as_array) else {
        return vec![];
    };
    items
        .iter()
        .filter_map(|entry| {
            let name = entry.get("name")?.as_str()?.to_string();
            Some(RegistryCatalogItem {
                address: address_for(source, official_base, &name),
                title: entry
                    .get("title")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
                item_type: entry
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
                description: entry
                    .get("description")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
                source: source.to_string(),
                name,
            })
        })
        .collect()
}

fn matches_query(item: &RegistryCatalogItem, query: &str) -> bool {
    let query = query.to_lowercase();
    item.name.to_lowercase().contains(&query)
        || item
            .title
            .as_deref()
            .is_some_and(|title| title.to_lowercase().contains(&query))
        || item
            .description
            .as_deref()
            .is_some_and(|description| description.to_lowercase().contains(&query))
}

/// Browses all configured catalogs, or one namespace or URL source (`searchRegistryCatalog` /
/// `browseRegistryCatalog` combined: adam has no separate CLI-presentation layer to split from).
pub async fn search(
    io: &dyn Io,
    config: &RegistryConfig,
    query: Option<&str>,
    source: Option<&str>,
    limit: Option<usize>,
) -> Result<RegistryCatalogResult, RegistryError> {
    if let Some(source) = source
        && !source.starts_with('@')
        && !source.starts_with("http://")
        && !source.starts_with("https://")
    {
        return Err(RegistryError::message(format!(
            "Registry sources must be a namespace or URL: {source}"
        )));
    }

    // Merge in the `@skills` built-in, mirroring eve's `readEveRegistryConfig` (the
    // registry-command-facing wrapper around `readRegistryConfig` used by every catalog command).
    let config = &crate::config::with_built_in_registries(config.clone());

    let official_base = official_registry_base()?;
    let sources: Vec<String> = match source {
        Some(source) => vec![source.to_string()],
        None => {
            let mut sources = vec![official_base.clone()];
            // eve's `withBuiltInRegistries` puts the built-in `@skills` ahead of configured
            // namespaces.
            let skills = crate::address::SKILLS_REGISTRY;
            if query.is_some() && config.registries.contains_key(skills) {
                sources.push(skills.to_string());
            }
            for namespace in config.registries.keys() {
                if namespace != skills {
                    sources.push(namespace.clone());
                }
            }
            sources
        }
    };
    let limit = limit.unwrap_or(100);

    let fetches = sources.iter().map(|source| {
        let source = source.clone();
        let official_base = official_base.clone();
        async move {
            let url = match catalog_url(&source, config, &official_base) {
                Ok(url) => url,
                Err(error) => return (source, Err(error.to_string())),
            };
            match io.fetch_json(&url).await {
                Ok(document) => (source, Ok(document)),
                Err(error) => (source, Err(error.to_string())),
            }
        }
    });
    let responses = join_all(fetches).await;

    let mut errors = Vec::new();
    let mut items_by_source: BTreeMap<String, Vec<RegistryCatalogItem>> = BTreeMap::new();
    for (source, response) in responses {
        match response {
            Ok(document) => {
                let mut entries = parse_catalog_entries(&source, &official_base, &document);
                if let Some(query) = query {
                    entries.retain(|item| matches_query(item, query));
                }
                items_by_source.insert(source, entries);
            }
            Err(message) => errors.push(RegistryCatalogError {
                message,
                registry: source,
            }),
        }
    }

    let mut metadata_by_address: BTreeMap<String, RegistrySearchMetadata> = BTreeMap::new();
    // Enrich and filter official results. Re-fetches the (small, cacheable-by-the-caller) official
    // catalog document rather than threading the first fetch's raw JSON through, keeping the
    // per-source fetch loop above uniform across sources.
    if items_by_source.contains_key(&official_base) {
        let url = catalog_url(&official_base, config, &official_base)?;
        if let Ok(document) = io.fetch_json(&url).await {
            metadata_by_address = parse_official_registry_search_metadata(&document)
                .into_iter()
                .collect();
        }
        if let Some(official_items) = items_by_source.get_mut(&official_base) {
            official_items.retain(|item| {
                metadata_by_address
                    .get(&item.address)
                    .and_then(|meta| meta.hidden)
                    != Some(true)
            });
            official_items.sort_by_key(|item| {
                let native = metadata_by_address
                    .get(&item.address)
                    .and_then(|meta| meta.implementation)
                    == Some(Implementation::Native);
                if native { 0 } else { 1 }
            });
        }
    }

    let mut items: Vec<RegistryCatalogItem> = Vec::new();
    let mut total = 0usize;
    let mut source_totals = Vec::new();
    for source in &sources {
        if let Some(entries) = items_by_source.get(source) {
            total += entries.len();
            source_totals.push((source.clone(), entries.len()));
            items.extend(entries.iter().take(limit).cloned());
        }
    }

    Ok(RegistryCatalogResult {
        items,
        total,
        errors,
        source_totals,
        metadata: metadata_by_address,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FakeIo;
    use serde_json::json;

    #[tokio::test]
    async fn searches_the_official_registry_and_applies_hidden_filtering_and_native_first_sort() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/registry.json"),
            json!({
                "items": [
                    {"name": "channel/chat-sdk", "type": "registry:channel", "meta": {"adam": {"implementation": "chat-sdk"}}},
                    {"name": "channel/slack", "type": "registry:channel", "meta": {"adam": {"implementation": "native"}}},
                    {"name": "internal/secret", "type": "registry:tool", "meta": {"adam": {"hidden": true}}},
                ]
            }),
        );
        let config = RegistryConfig::default();
        let result = search(&io, &config, None, None, None).await.unwrap();
        let names: Vec<&str> = result.items.iter().map(|item| item.name.as_str()).collect();
        assert_eq!(names, vec!["channel/slack", "channel/chat-sdk"]);
    }

    #[tokio::test]
    async fn queries_a_namespaced_source_and_builds_its_address() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/registry.json"),
            json!({"items": []}),
        );
        io.seed_json(
            "https://example.com/r/registry.json",
            json!({"items": [{"name": "crm", "title": "CRM"}]}),
        );
        let mut config = RegistryConfig::default();
        config.registries.insert(
            "@acme".to_string(),
            crate::config::RegistrySource::Url("https://example.com/r/{name}.json".to_string()),
        );
        let result = search(&io, &config, None, Some("@acme"), None)
            .await
            .unwrap();
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].address, "@acme/crm");
    }

    #[tokio::test]
    async fn aggregates_a_per_source_error_without_failing_the_whole_call() {
        let io = FakeIo::new();
        // Official registry.json is intentionally not seeded, so its fetch fails.
        let config = RegistryConfig::default();
        let result = search(&io, &config, None, None, None).await.unwrap();
        assert_eq!(result.errors.len(), 1);
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        assert_eq!(result.errors[0].registry, official_base);
    }

    #[tokio::test]
    async fn rejects_an_invalid_source() {
        let io = FakeIo::new();
        let config = RegistryConfig::default();
        assert!(
            search(&io, &config, None, Some("not-a-namespace"), None)
                .await
                .is_err()
        );
    }
}
