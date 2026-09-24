//! `search_registry` (`extension/subagents/agent/tools/search_registry.ts`).
//!
//! Reads the published registry index directly rather than through `adam-registry`'s client: the
//! index-URL rules are restated here for exactly the reason eve restates them — that module
//! reaches the registry *client*, which has no place in an agent runtime. Only the URL resolution
//! is shared, through [`adam_registry::address::resolve_official_registry_url`], so the agent and
//! the CLI always trust the same registry.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_protocol::{JsonObject, JsonValue};
use adam_registry::address::{
    ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV, AddressError, resolve_official_registry_url,
};
use adam_sandbox::env::SandboxEnv;
use adam_tools::schema::{
    array, boolean, described, integer, integer_min, integer_range, optional, required,
    schema_object, strict_object, string, string_enum,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::filesystem::{SOURCE_MOUNT, SourceFileSandbox};

/// Registry categories an integration search can be narrowed to.
pub const CATEGORIES: [&str; 5] = [
    "channel",
    "connection",
    "extension",
    "instrumentation",
    "memory",
];

const INDEX_PATH: &str = "/registry.json";
const DEFAULT_LIMIT: usize = 10;
const MAX_LIMIT: usize = 25;
const MIN_RELATIVE_SCORE: f64 = 0.4;
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// The catalog changes when adam releases, not between turns, so one fetch can serve a whole
/// conversation. A stale-tolerant read is correct here.
const CACHE_TTL_MS: u64 = 5 * 60_000;
/// The authored `agent/` directory is mounted here.
const AUTHORED_SOURCE_MOUNT: &str = SOURCE_MOUNT;
const AUTHORED_PREFIX: &str = "agent/";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Category {
    Channel,
    Connection,
    Extension,
    Instrumentation,
    Memory,
}

impl Category {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "channel" => Some(Category::Channel),
            "connection" => Some(Category::Connection),
            "extension" => Some(Category::Extension),
            "instrumentation" => Some(Category::Instrumentation),
            "memory" => Some(Category::Memory),
            _ => None,
        }
    }
}

/// One catalog entry, narrowed from the published registry index.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogEntry {
    pub address: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<Category>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires: Option<String>,
    /// Authored path this item installs, used to detect an existing install.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authored_target: Option<String>,
    /// Whether `meta.adam.setup` declares one or more setup commands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declares_setup: Option<bool>,
    /// Names of environment variables the item declares.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_vars: Option<Vec<String>>,
}

/// One row returned to the model.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FoundIntegration {
    pub address: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<Category>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installed: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrationPage {
    pub has_more: bool,
    pub items: Vec<FoundIntegration>,
    pub next_offset: Option<usize>,
    pub total: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchRegistryError {
    pub registry: String,
    pub message: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchRegistryResult {
    pub items: Vec<FoundIntegration>,
    pub errors: Vec<SearchRegistryError>,
    pub total: usize,
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<usize>,
}

fn optional_string(value: Option<&JsonValue>) -> Option<String> {
    value
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// adam registry addresses carry their category as the leading path segment. Package-scoped items
/// such as `adam/self-modification` have no recognized category, so the field stays absent rather
/// than being guessed.
fn category_of(address: &str) -> Option<Category> {
    let (segment, _) = address.split_once('/')?;
    Category::parse(segment)
}

/// A readable title for an item that publishes none, matching how the adam CLI labels rows.
fn title_from_address(address: &str) -> String {
    address
        .rsplit('/')
        .next()
        .unwrap_or(address)
        .split('-')
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => format!("{}{}", first.to_uppercase(), chars.as_str()),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Reads the adam-owned metadata block from one index entry (`meta.adam`). An added field
/// degrades to an absent value here instead of a parse failure.
fn adam_metadata(entry: &JsonObject) -> JsonObject {
    entry
        .get("meta")
        .and_then(JsonValue::as_object)
        .and_then(|meta| meta.get("adam"))
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default()
}

/// First authored file the item installs; identifies an existing install.
fn authored_target_of(entry: &JsonObject) -> Option<String> {
    entry
        .get("files")
        .and_then(JsonValue::as_array)?
        .iter()
        .filter_map(JsonValue::as_object)
        .find_map(|file| {
            optional_string(file.get("target")).filter(|target| target.starts_with(AUTHORED_PREFIX))
        })
}

fn declared_env_vars(entry: &JsonObject) -> Vec<String> {
    entry
        .get("envVars")
        .and_then(JsonValue::as_object)
        .map(|vars| vars.keys().cloned().collect())
        .unwrap_or_default()
}

/// Narrows the published registry index into catalog entries. Unreadable entries are skipped
/// rather than failing the whole search.
pub fn parse_registry_index(value: &JsonValue) -> Vec<CatalogEntry> {
    let Some(items) = value
        .as_object()
        .and_then(|record| record.get("items"))
        .and_then(JsonValue::as_array)
    else {
        return Vec::new();
    };
    let mut entries = Vec::new();
    for item in items.iter().filter_map(JsonValue::as_object) {
        let Some(address) = optional_string(item.get("name")) else {
            continue;
        };
        let adam = adam_metadata(item);
        if adam.get("hidden") == Some(&JsonValue::Bool(true)) {
            continue;
        }
        let env_vars = declared_env_vars(item);
        entries.push(CatalogEntry {
            title: optional_string(item.get("title"))
                .unwrap_or_else(|| title_from_address(&address)),
            category: category_of(&address),
            description: optional_string(item.get("description")),
            requires: optional_string(adam.get("requires")),
            authored_target: authored_target_of(item),
            declares_setup: match adam.get("setup") {
                Some(value) if !value.is_null() => Some(true),
                _ => None,
            },
            env_vars: if env_vars.is_empty() {
                None
            } else {
                Some(env_vars)
            },
            address,
        });
    }
    entries
}

/// Inputs to [`select_integration_page`].
#[derive(Clone, Debug, Default)]
pub struct IntegrationSelection<'a> {
    pub category: Option<Category>,
    pub entries: &'a [CatalogEntry],
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub query: Option<String>,
}

/// Filters and bounds catalog entries for one search.
pub fn select_integrations(input: IntegrationSelection<'_>) -> Vec<FoundIntegration> {
    select_integration_page(input).items
}

pub fn select_integration_page(input: IntegrationSelection<'_>) -> IntegrationPage {
    let limit = input.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let offset = input.offset.unwrap_or(0);
    let query = input.query.unwrap_or_default().to_lowercase();
    let terms: Vec<&str> = query.split_whitespace().collect();

    struct Searchable<'a> {
        entry: &'a CatalogEntry,
        haystack: String,
        primary_terms: String,
        index: usize,
    }
    let searchable: Vec<Searchable<'_>> = input
        .entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let primary_terms = format!("{} {}", entry.address, entry.title).to_lowercase();
            let haystack = format!(
                "{primary_terms} {}",
                entry.description.clone().unwrap_or_default()
            )
            .to_lowercase();
            Searchable {
                entry,
                haystack,
                primary_terms,
                index,
            }
        })
        .collect();

    let term_weights: Vec<(&str, f64)> = terms
        .iter()
        .map(|term| {
            let document_frequency = searchable
                .iter()
                .filter(|candidate| candidate.haystack.contains(term))
                .count();
            (
                *term,
                ((searchable.len() as f64 + 1.0) / (document_frequency as f64 + 1.0)).ln() + 1.0,
            )
        })
        .collect();

    let mut ranked: Vec<(&Searchable<'_>, f64)> = searchable
        .iter()
        .filter_map(|candidate| {
            if let Some(category) = input.category
                && candidate.entry.category != Some(category)
            {
                return None;
            }
            if terms.is_empty() {
                return Some((candidate, 0.0));
            }
            let score = term_weights.iter().fold(0.0, |total, (term, weight)| {
                if candidate.primary_terms.contains(term) {
                    total + 2.0 * weight
                } else if candidate.haystack.contains(term) {
                    total + weight
                } else {
                    total
                }
            });
            if score > 0.0 {
                Some((candidate, score))
            } else {
                None
            }
        })
        .collect();
    ranked.sort_by(|left, right| {
        right
            .1
            .partial_cmp(&left.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(left.0.index.cmp(&right.0.index))
    });
    let minimum_score = ranked.first().map(|(_, score)| *score).unwrap_or(0.0) * MIN_RELATIVE_SCORE;
    let matches: Vec<&Searchable<'_>> = ranked
        .into_iter()
        .filter(|(_, score)| *score >= minimum_score)
        .map(|(candidate, _)| candidate)
        .collect();

    let items: Vec<FoundIntegration> = matches
        .iter()
        .skip(offset)
        .take(limit)
        .map(|candidate| FoundIntegration {
            address: candidate.entry.address.clone(),
            title: candidate.entry.title.clone(),
            category: candidate.entry.category,
            description: candidate.entry.description.clone(),
            requires: candidate.entry.requires.clone(),
            installed: None,
        })
        .collect();
    let next_offset = offset + items.len();
    IntegrationPage {
        has_more: next_offset < matches.len(),
        next_offset: (next_offset < matches.len()).then_some(next_offset),
        total: matches.len(),
        items,
    }
}

/// The official registry's index URL.
pub fn official_registry_index_url() -> String {
    format!(
        "{}{INDEX_PATH}",
        resolve_official_registry_url(None).unwrap_or_default()
    )
}

/// Resolves the index URL, honoring the same development override the adam CLI reads. The
/// override decides which registry the agent trusts, so it enforces the CLI's rules: HTTP(S)
/// only, no embedded credentials, no query or fragment.
pub fn resolve_registry_index_url(configured: Option<&str>) -> Result<String, AddressError> {
    Ok(format!(
        "{}{INDEX_PATH}",
        resolve_official_registry_url(configured)?
    ))
}

/// Reads the override from an injected environment.
pub fn configured_registry_index_url(env: &dyn SandboxEnv) -> Result<String, AddressError> {
    resolve_registry_index_url(env.var(ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV).as_deref())
}

#[derive(Clone, Debug)]
struct CachedIndex {
    entries: Vec<CatalogEntry>,
    fetched_at_ms: u64,
    url: String,
}

static CACHE: LazyLock<Mutex<Option<CachedIndex>>> = LazyLock::new(|| Mutex::new(None));

/// Serializes the tests that use the process-level index cache (search_registry's and
/// registry_add's): they clear it and count fetches, so running them concurrently let one test
/// clear the cache between another's two searches.
#[cfg(test)]
pub(crate) static CACHE_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Clears the process-level index cache. Test seam.
pub fn clear_registry_index_cache() {
    *CACHE.lock() = None;
}

/// Fetches and caches the registry index for five minutes. `abort` is combined with the fetch
/// timeout (eve's `AbortSignal.any([ctx.abortSignal, AbortSignal.timeout(FETCH_TIMEOUT_MS)])`), so
/// a cancelled turn does not leave the in-flight registry fetch running to its own timeout.
pub async fn load_registry_index(
    url: &str,
    now_ms: u64,
    abort: &CancelToken,
) -> Result<Vec<CatalogEntry>, crate::SelfModificationError> {
    if let Some(cached) = CACHE.lock().as_ref()
        && cached.url == url
        && now_ms.saturating_sub(cached.fetched_at_ms) < CACHE_TTL_MS
    {
        return Ok(cached.entries.clone());
    }
    // The official registry is built into the binary (and a local override directory is read from
    // disk); only a hosted override needs the network.
    let local_base = url
        .strip_suffix(INDEX_PATH)
        .filter(|base| base.starts_with(adam_registry::embedded::LOCAL_REGISTRY_SCHEME));
    let value: JsonValue = match adam_registry::embedded::serve(url, local_base) {
        Some(served) => {
            served.map_err(|error| crate::SelfModificationError::new(error.to_string()))?
        }
        None => fetch_registry_index(url, abort).await?,
    };
    let entries = parse_registry_index(&value);
    *CACHE.lock() = Some(CachedIndex {
        entries: entries.clone(),
        fetched_at_ms: now_ms,
        url: url.to_string(),
    });
    Ok(entries)
}

async fn fetch_registry_index(
    url: &str,
    abort: &CancelToken,
) -> Result<JsonValue, crate::SelfModificationError> {
    let request = reqwest::Client::new()
        .get(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .timeout(FETCH_TIMEOUT)
        .send();
    let response = tokio::select! {
        result = request => result.map_err(|error| crate::SelfModificationError::new(error.to_string()))?,
        () = abort.cancelled() => {
            return Err(crate::SelfModificationError::new(
                "The turn was cancelled before the adam registry responded.",
            ));
        }
    };
    if !response.status().is_success() {
        return Err(crate::SelfModificationError::new(format!(
            "Could not read the adam registry ({}).",
            response.status().as_u16()
        )));
    }
    response
        .json()
        .await
        .map_err(|error| crate::SelfModificationError::new(error.to_string()))
}

/// Annotates each row with whether the authored tree already holds its file. Development mounts
/// the authored `agent/` directory at `/source`, so `agent/channels/slack.rs` is
/// `/source/channels/slack.rs`. The field is left absent — never `false` — when the source cannot
/// be read, so "unknown" is not reported as "not installed".
pub async fn annotate_installed(
    sandbox: Option<&dyn SourceFileSandbox>,
    entries: &[CatalogEntry],
    rows: Vec<FoundIntegration>,
) -> Vec<FoundIntegration> {
    let target_for = |address: &str| {
        entries
            .iter()
            .find(|entry| entry.address == address)
            .and_then(|entry| entry.authored_target.clone())
    };
    if rows.iter().all(|row| target_for(&row.address).is_none()) {
        return rows;
    }
    let Some(sandbox) = sandbox else {
        return rows;
    };
    let mut annotated = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(target) = target_for(&row.address) else {
            annotated.push(row);
            continue;
        };
        let path = format!(
            "{AUTHORED_SOURCE_MOUNT}/{}",
            &target[AUTHORED_PREFIX.len()..]
        );
        match sandbox.read_text_file(&path).await {
            Ok(content) => annotated.push(FoundIntegration {
                installed: Some(content.is_some()),
                ..row
            }),
            Err(_) => annotated.push(row),
        }
    }
    annotated
}

pub const SEARCH_REGISTRY_DESCRIPTION: &str = "Search the adam registry for integrations this project can add: channels, MCP connections, extensions, memory providers, and observability. Read-only — it installs nothing. Call it before writing an integration by hand, then pass an exact item address (for example `channel/slack`) to registry_add.";

pub fn search_registry_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        optional(
            "query",
            described(
                query_schema(),
                "Free-text match against integration names, titles, and descriptions.",
            ),
        ),
        optional(
            "category",
            described(
                string_enum(&CATEGORIES),
                "Restrict results to one registry category.",
            ),
        ),
        optional(
            "limit",
            described(
                integer_range(1, MAX_LIMIT as i64),
                &format!(
                    "Maximum number of items to return (default {DEFAULT_LIMIT}, maximum {MAX_LIMIT})."
                ),
            ),
        ),
        optional(
            "offset",
            described(
                integer_min(0),
                "Number of matching items to skip. Use nextOffset from a prior result to retrieve the next page.",
            ),
        ),
    ]))
}

/// `z.string().max(200)`.
fn query_schema() -> JsonValue {
    serde_json::json!({ "type": "string", "maxLength": 200 })
}

pub fn search_registry_output_schema() -> JsonObject {
    schema_object(strict_object(&[
        required(
            "items",
            array(strict_object(&[
                required("address", string()),
                required("title", string()),
                optional("description", string()),
                optional("category", string()),
                optional("requires", string()),
                optional("installed", boolean()),
            ])),
        ),
        required(
            "errors",
            array(strict_object(&[
                required("registry", string()),
                required("message", string()),
            ])),
        ),
        required("total", integer()),
        required("hasMore", boolean()),
        optional("nextOffset", integer()),
    ]))
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchRegistryInput {
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub offset: Option<usize>,
}

/// Runs one search. `sandbox` is `None` when the source mount cannot be read.
pub async fn execute_search_registry(
    input: SearchRegistryInput,
    url: Result<String, AddressError>,
    now_ms: u64,
    sandbox: Option<&dyn SourceFileSandbox>,
    abort: &CancelToken,
) -> SearchRegistryResult {
    let url = match url {
        Ok(url) => url,
        Err(error) => {
            return SearchRegistryResult {
                errors: vec![SearchRegistryError {
                    message: error.to_string(),
                    registry: "adam".to_string(),
                }],
                ..Default::default()
            };
        }
    };
    let mut errors = Vec::new();
    let entries = match load_registry_index(&url, now_ms, abort).await {
        Ok(entries) => entries,
        Err(error) => {
            errors.push(SearchRegistryError {
                message: error.to_string(),
                registry: url.clone(),
            });
            Vec::new()
        }
    };
    let page = select_integration_page(IntegrationSelection {
        category: input.category.as_deref().and_then(Category::parse),
        entries: &entries,
        limit: input.limit,
        offset: input.offset,
        query: input.query,
    });
    SearchRegistryResult {
        items: annotate_installed(sandbox, &entries, page.items).await,
        errors,
        total: page.total,
        has_more: page.has_more,
        next_offset: page.next_offset,
    }
}

/// The `search_registry` tool definition.
pub fn search_registry(env: Arc<dyn SandboxEnv>) -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        SEARCH_REGISTRY_DESCRIPTION,
        search_registry_input_schema(),
        Arc::new(move |input, ctx| {
            let env = env.clone();
            Box::pin(async move {
                let input: SearchRegistryInput = adam_tools::parse_input(input)?;
                let sandbox = ctx.get_sandbox().await.ok();
                let sandbox: Option<Box<dyn SourceFileSandbox>> = sandbox.map(|session| {
                    Box::new(crate::git::SandboxSessionSurface::new(session))
                        as Box<dyn SourceFileSandbox>
                });
                let result = execute_search_registry(
                    input,
                    configured_registry_index_url(env.as_ref()),
                    crate::extension::now_ms(),
                    sandbox.as_deref(),
                    ctx.abort(),
                )
                .await;
                Ok(ToolOutcome::Value(adam_tools::to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(search_registry_output_schema());
    definition
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use serde_json::json;

    pub fn index() -> JsonValue {
        json!({
          "items": [
            {
              "name": "channel/slack",
              "title": "Slack",
              "description": "Talk to the agent from Slack.",
              "files": [{ "target": "agent/channels/slack.rs" }],
              "meta": { "adam": { "requires": ">=0.30.0" } }
            },
            {
              "name": "channel/discord",
              "title": "Discord",
              "description": "Talk to the agent from Discord.",
              "files": [{ "target": "agent/channels/discord.rs" }]
            },
            {
              "name": "connection/notion",
              "title": "Notion",
              "description": "Read and write Notion pages.",
              "files": [{ "target": "agent/connections/notion.rs" }]
            },
            {
              "name": "channel/linear",
              "title": "Linear Agent",
              "description": "Receive delegated Linear work.",
              "meta": { "adam": { "setup": { "package": "adam", "bin": "adam", "args": ["integration", "setup", "linear"] } } }
            },
            {
              "name": "connection/linear",
              "title": "Linear MCP",
              "description": "Search and update Linear through MCP.",
              "meta": { "adam": { "setup": { "package": "adam", "bin": "adam", "args": ["integration", "connect", "linear"] } } }
            },
            {
              "name": "instrumentation/langfuse-tracing",
              "files": [{ "target": "agent/instrumentation/langfuse-tracing.rs" }]
            },
            { "name": 42 }
          ]
        })
    }

    pub fn catalog() -> Vec<CatalogEntry> {
        parse_registry_index(&index())
    }

    /// A source mount built from a path → contents map.
    pub struct FakeSource(pub std::collections::HashMap<String, String>);

    impl FakeSource {
        pub fn with(path: &str, contents: &str) -> Self {
            Self(std::collections::HashMap::from([(
                path.to_string(),
                contents.to_string(),
            )]))
        }
    }

    impl SourceFileSandbox for FakeSource {
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn read_text_file(
            &self,
            path: &str,
        ) -> adam_definitions::BoxFuture<'_, Result<Option<String>, adam_definitions::BoxError>>
        {
            let value = self.0.get(path).cloned();
            Box::pin(async move { Ok(value) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            _content: String,
        ) -> adam_definitions::BoxFuture<'_, Result<(), adam_definitions::BoxError>> {
            Box::pin(async move { Err("read-only".into()) })
        }
    }

    /// A source mount that cannot be read at all.
    pub struct UnreadableSource;

    impl SourceFileSandbox for UnreadableSource {
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn read_text_file(
            &self,
            _path: &str,
        ) -> adam_definitions::BoxFuture<'_, Result<Option<String>, adam_definitions::BoxError>>
        {
            Box::pin(async move { Err("no sandbox".into()) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            _content: String,
        ) -> adam_definitions::BoxFuture<'_, Result<(), adam_definitions::BoxError>> {
            Box::pin(async move { Err("no sandbox".into()) })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn addresses(rows: &[FoundIntegration]) -> Vec<&str> {
        rows.iter().map(|row| row.address.as_str()).collect()
    }

    fn selection(entries: &[CatalogEntry]) -> IntegrationSelection<'_> {
        IntegrationSelection {
            entries,
            ..Default::default()
        }
    }

    #[test]
    fn narrows_published_entries_and_skips_unreadable_ones() {
        let entries = catalog();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.address.as_str())
                .collect::<Vec<_>>(),
            vec![
                "channel/slack",
                "channel/discord",
                "connection/notion",
                "channel/linear",
                "connection/linear",
                "instrumentation/langfuse-tracing",
            ]
        );
        assert_eq!(
            entries[0],
            CatalogEntry {
                address: "channel/slack".into(),
                authored_target: Some("agent/channels/slack.rs".into()),
                category: Some(Category::Channel),
                description: Some("Talk to the agent from Slack.".into()),
                requires: Some(">=0.30.0".into()),
                title: "Slack".into(),
                declares_setup: None,
                env_vars: None,
            }
        );
    }

    #[test]
    fn keeps_linear_channel_and_connection_entries_separate() {
        let entries = catalog();
        let linear: Vec<(&str, Option<Category>)> = entries
            .iter()
            .filter(|entry| entry.address.ends_with("/linear"))
            .map(|entry| (entry.address.as_str(), entry.category))
            .collect();
        assert_eq!(
            linear,
            vec![
                ("channel/linear", Some(Category::Channel)),
                ("connection/linear", Some(Category::Connection)),
            ]
        );
    }

    #[test]
    fn recognizes_memory_registry_items() {
        let entries = parse_registry_index(
            &json!({ "items": [{ "name": "memory/file", "title": "File memory" }] }),
        );
        assert_eq!(
            entries,
            vec![CatalogEntry {
                address: "memory/file".into(),
                category: Some(Category::Memory),
                title: "File memory".into(),
                ..Default::default()
            }]
        );
    }

    #[test]
    fn labels_an_item_that_publishes_no_title() {
        let entries = catalog();
        let entry = entries
            .iter()
            .find(|entry| entry.address == "instrumentation/langfuse-tracing")
            .unwrap();
        assert_eq!(entry.title, "Langfuse Tracing");
    }

    #[test]
    fn returns_nothing_for_a_malformed_index() {
        assert!(parse_registry_index(&JsonValue::Null).is_empty());
        assert!(parse_registry_index(&json!({ "items": "nope" })).is_empty());
    }

    #[test]
    fn omits_items_hidden_from_registry_search() {
        let entries = parse_registry_index(&json!({
            "items": [
                { "name": "adam/self-modification" },
                { "name": "experimental/self-modification", "meta": { "adam": { "hidden": true } } }
            ]
        }));
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.address.as_str())
                .collect::<Vec<_>>(),
            vec!["adam/self-modification"]
        );
    }

    #[test]
    fn reads_whether_an_item_declares_a_setup_flow() {
        let entries = parse_registry_index(&json!({
            "items": [
                { "name": "channel/slack", "meta": { "adam": { "setup": { "bin": "adam" } } } },
                { "name": "extension/browserbase" }
            ]
        }));
        assert_eq!(entries[0].declares_setup, Some(true));
        assert_eq!(entries[1].declares_setup, None);
    }

    #[test]
    fn reads_an_items_declared_environment_variable_names() {
        let entries = parse_registry_index(&json!({
            "items": [
                { "name": "extension/browserbase", "envVars": { "BROWSERBASE_API_KEY": "", "BROWSERBASE_PROJECT_ID": "" } },
                { "name": "channel/discord", "envVars": {} }
            ]
        }));
        assert_eq!(
            entries[0].env_vars.as_deref(),
            Some(
                [
                    "BROWSERBASE_API_KEY".to_string(),
                    "BROWSERBASE_PROJECT_ID".to_string()
                ]
                .as_slice()
            )
        );
        assert_eq!(entries[1].env_vars, None);
    }

    #[test]
    fn returns_entries_that_match_any_query_term_and_ranks_stronger_matches_first() {
        let entries = catalog();
        assert_eq!(
            addresses(&select_integrations(IntegrationSelection {
                query: Some("notion pages".into()),
                ..selection(&entries)
            })),
            vec!["connection/notion"]
        );
        assert_eq!(
            addresses(&select_integrations(IntegrationSelection {
                category: Some(Category::Channel),
                query: Some("Slack channel integration".into()),
                ..selection(&entries)
            })),
            vec!["channel/slack", "channel/discord", "channel/linear"]
        );
        assert_eq!(
            addresses(&select_integrations(IntegrationSelection {
                query: Some("linear agent".into()),
                ..selection(&entries)
            })),
            vec!["channel/linear", "connection/linear"]
        );
        assert_eq!(
            addresses(&select_integrations(IntegrationSelection {
                query: Some("agent notion".into()),
                ..selection(&entries)
            })),
            vec!["connection/notion", "channel/linear"]
        );
        assert!(
            select_integrations(IntegrationSelection {
                query: Some("nothing here".into()),
                ..selection(&entries)
            })
            .is_empty()
        );
    }

    #[test]
    fn filters_integrations_by_their_address_category() {
        let entries = catalog();
        assert_eq!(
            addresses(&select_integrations(IntegrationSelection {
                category: Some(Category::Channel),
                ..selection(&entries)
            })),
            vec!["channel/slack", "channel/discord", "channel/linear"]
        );
    }

    #[test]
    fn filters_memory_integrations() {
        let entries = parse_registry_index(&json!({
            "items": [
                { "name": "memory/file", "title": "File memory" },
                { "name": "extension/browser", "title": "Browser" }
            ]
        }));
        assert_eq!(
            select_integrations(IntegrationSelection {
                category: Some(Category::Memory),
                ..selection(&entries)
            }),
            vec![FoundIntegration {
                address: "memory/file".into(),
                category: Some(Category::Memory),
                title: "File memory".into(),
                ..Default::default()
            }]
        );
        assert!(
            serde_json::to_string(&search_registry_input_schema())
                .unwrap()
                .contains("\"memory\"")
        );
    }

    #[test]
    fn bounds_the_result_count() {
        let entries = catalog();
        assert_eq!(
            select_integrations(IntegrationSelection {
                limit: Some(2),
                ..selection(&entries)
            })
            .len(),
            2
        );
        assert_eq!(
            select_integrations(IntegrationSelection {
                limit: Some(500),
                ..selection(&entries)
            })
            .len(),
            6
        );
    }

    #[test]
    fn reports_totals_and_provides_an_offset_for_the_next_page() {
        let entries = catalog();
        let page = select_integration_page(IntegrationSelection {
            limit: Some(2),
            ..selection(&entries)
        });
        assert_eq!(
            page,
            IntegrationPage {
                has_more: true,
                items: vec![
                    FoundIntegration {
                        address: "channel/slack".into(),
                        category: Some(Category::Channel),
                        description: Some("Talk to the agent from Slack.".into()),
                        requires: Some(">=0.30.0".into()),
                        title: "Slack".into(),
                        installed: None,
                    },
                    FoundIntegration {
                        address: "channel/discord".into(),
                        category: Some(Category::Channel),
                        description: Some("Talk to the agent from Discord.".into()),
                        title: "Discord".into(),
                        requires: None,
                        installed: None,
                    },
                ],
                next_offset: Some(2),
                total: 6,
            }
        );
        let page = select_integration_page(IntegrationSelection {
            limit: Some(2),
            offset: Some(4),
            ..selection(&entries)
        });
        assert!(!page.has_more);
        assert_eq!(
            addresses(&page.items),
            vec!["connection/linear", "instrumentation/langfuse-tracing"]
        );
        assert_eq!(page.total, 6);
    }

    #[test]
    fn returns_presentation_fields_only() {
        let entries = catalog();
        let rows = select_integrations(IntegrationSelection {
            query: Some("slack".into()),
            ..selection(&entries)
        });
        assert_eq!(
            rows[0],
            FoundIntegration {
                address: "channel/slack".into(),
                category: Some(Category::Channel),
                description: Some("Talk to the agent from Slack.".into()),
                requires: Some(">=0.30.0".into()),
                title: "Slack".into(),
                installed: None,
            }
        );
    }

    #[test]
    fn defaults_to_the_official_registry_index() {
        assert_eq!(
            resolve_registry_index_url(None).unwrap(),
            "adam://registry/registry.json"
        );
        assert_eq!(
            official_registry_index_url(),
            "adam://registry/registry.json"
        );
    }

    #[tokio::test]
    async fn loads_the_embedded_registry_index_offline() {
        let _cache = CACHE_TEST_LOCK.lock().await;
        let entries = load_registry_index(&official_registry_index_url(), 0, &CancelToken::new())
            .await
            .expect("embedded index");
        assert!(
            entries.iter().any(|entry| entry.address == "channel/slack"),
            "{entries:?}"
        );
    }

    #[test]
    fn honors_an_http_override_trailing_slash_included() {
        assert_eq!(
            resolve_registry_index_url(Some("http://localhost:4000/r")).unwrap(),
            "http://localhost:4000/r/registry.json"
        );
        assert_eq!(
            resolve_registry_index_url(Some("http://localhost:4000/r/")).unwrap(),
            "http://localhost:4000/r/registry.json"
        );
    }

    #[test]
    fn rejects_an_override_that_is_not_a_plain_http_location() {
        assert!(matches!(
            resolve_registry_index_url(Some("ftp://example.com/r")),
            Err(AddressError::NotHttp(_))
        ));
        assert!(matches!(
            resolve_registry_index_url(Some("https://user:pass@example.com/r")),
            Err(AddressError::HasCredentials(_))
        ));
        assert!(matches!(
            resolve_registry_index_url(Some("https://example.com/r?token=abc")),
            Err(AddressError::HasQueryOrFragment(_))
        ));
    }

    async fn index_server(status: u16) -> MockServer {
        let server = MockServer::start().await;
        let response = if status == 200 {
            ResponseTemplate::new(200).set_body_json(index())
        } else {
            ResponseTemplate::new(status)
        };
        Mock::given(method("GET"))
            .and(path("/registry.json"))
            .respond_with(response)
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn returns_catalog_rows_with_installed_state_from_the_source_mount() {
        let _cache = CACHE_TEST_LOCK.lock().await;
        clear_registry_index_cache();
        let server = index_server(200).await;
        let source = FakeSource::with("/source/channels/slack.rs", "// slack");
        let result = execute_search_registry(
            SearchRegistryInput {
                category: Some("channel".into()),
                ..Default::default()
            },
            Ok(format!("{}/registry.json", server.uri())),
            0,
            Some(&source),
            &CancelToken::new(),
        )
        .await;
        assert_eq!(result.errors, Vec::new());
        assert!(!result.has_more);
        assert_eq!(result.total, 3);
        assert_eq!(
            result
                .items
                .iter()
                .map(|row| (row.address.as_str(), row.installed))
                .collect::<Vec<_>>(),
            vec![
                ("channel/slack", Some(true)),
                ("channel/discord", Some(false)),
                ("channel/linear", None),
            ]
        );
        clear_registry_index_cache();
    }

    #[tokio::test]
    async fn leaves_installed_absent_when_the_source_cannot_be_read() {
        let _cache = CACHE_TEST_LOCK.lock().await;
        clear_registry_index_cache();
        let server = index_server(200).await;
        let result = execute_search_registry(
            SearchRegistryInput {
                query: Some("slack".into()),
                ..Default::default()
            },
            Ok(format!("{}/registry.json", server.uri())),
            0,
            Some(&UnreadableSource),
            &CancelToken::new(),
        )
        .await;
        assert_eq!(result.total, 1);
        assert_eq!(result.items[0].address, "channel/slack");
        assert_eq!(result.items[0].installed, None);
        clear_registry_index_cache();
    }

    #[tokio::test]
    async fn reports_a_catalog_failure_instead_of_throwing() {
        let _cache = CACHE_TEST_LOCK.lock().await;
        clear_registry_index_cache();
        let server = index_server(503).await;
        let url = format!("{}/registry.json", server.uri());
        let result = execute_search_registry(
            SearchRegistryInput::default(),
            Ok(url.clone()),
            0,
            None,
            &CancelToken::new(),
        )
        .await;
        assert_eq!(
            result.errors,
            vec![SearchRegistryError {
                message: "Could not read the adam registry (503).".into(),
                registry: url,
            }]
        );
        assert!(result.items.is_empty());
        assert_eq!(result.total, 0);
        clear_registry_index_cache();
    }

    #[tokio::test]
    async fn reports_an_invalid_registry_override_without_fetching() {
        let _cache = CACHE_TEST_LOCK.lock().await;
        clear_registry_index_cache();
        let result = execute_search_registry(
            SearchRegistryInput::default(),
            resolve_registry_index_url(Some("ftp://example.com/r")),
            0,
            None,
            &CancelToken::new(),
        )
        .await;
        assert_eq!(result.errors.len(), 1);
        assert_eq!(result.errors[0].registry, "adam");
        assert!(result.errors[0].message.contains("HTTP(S) URL"));
    }

    #[tokio::test]
    async fn serves_repeat_searches_from_one_fetch() {
        let _cache = CACHE_TEST_LOCK.lock().await;
        clear_registry_index_cache();
        let server = index_server(200).await;
        let url = format!("{}/registry.json", server.uri());
        for query in ["slack", "notion"] {
            execute_search_registry(
                SearchRegistryInput {
                    query: Some(query.into()),
                    ..Default::default()
                },
                Ok(url.clone()),
                0,
                None,
                &CancelToken::new(),
            )
            .await;
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        clear_registry_index_cache();
    }

    #[tokio::test]
    async fn combines_the_turn_abort_signal_with_the_registry_timeout() {
        let _cache = CACHE_TEST_LOCK.lock().await;
        clear_registry_index_cache();
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/registry.json"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(index())
                    .set_delay(std::time::Duration::from_secs(2)),
            )
            .mount(&server)
            .await;
        let url = format!("{}/registry.json", server.uri());

        // Not cancelled: the fetch is unaffected by the combined signal.
        let never_cancelled = CancelToken::new();
        let uncancelled = execute_search_registry(
            SearchRegistryInput::default(),
            Ok(url.clone()),
            0,
            None,
            &never_cancelled,
        );
        let start = std::time::Instant::now();
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), uncancelled)
            .await
            .expect("uncancelled search settles");
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert!(start.elapsed() >= std::time::Duration::from_secs(2));
        clear_registry_index_cache();

        // Cancelled mid-flight: the combined signal aborts the request well before the mock's
        // artificial delay elapses, instead of waiting out the registry's own timeout.
        let abort = CancelToken::new();
        let cancel = abort.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            cancel.cancel();
        });
        let start = std::time::Instant::now();
        let result =
            execute_search_registry(SearchRegistryInput::default(), Ok(url), 0, None, &abort).await;
        assert!(
            start.elapsed() < std::time::Duration::from_secs(1),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(result.errors.len(), 1);
        assert!(
            result.errors[0].message.contains("cancelled"),
            "{:?}",
            result.errors[0]
        );
        clear_registry_index_cache();
    }
}
