//! `adam add` + `adam registry search|list|view|add` (`cli/commands/registry.ts`), wired
//! to `adam-registry`.

use std::path::Path;

use adam_registry::presentation::{SearchSection, format_search_results, registry_view_text};
use adam_registry::{
    Io, RealIo, RegistryConfig, add_registry_mappings, read_registry_config, search, show,
};
use serde_json::json;

use crate::project::resolve_project;
use crate::registry_add::{AddLogger, StdioLogger};

/// Reads registry configuration (namespace mappings) from the Cargo.toml of the crate that owns
/// `app_root` (eve `resolveEveProjectContext(appRoot).environmentRoot`'s `package.json`): for an
/// `agents/<name>` workspace member, which has no `Cargo.toml` of its own, that is the shared
/// workspace root, not the member directory.
async fn config_for(
    app_root: &Path,
) -> anyhow::Result<(RealIo, RegistryConfig, std::path::PathBuf)> {
    let io = RealIo::new();
    let cargo_toml = crate::project::package_root(app_root).join("Cargo.toml");
    let config = read_registry_config(&io, &cargo_toml)
        .await
        .unwrap_or_default();
    Ok((io, config, cargo_toml))
}

/// `adam add` options (`registerRegistryCommands`' `add` flags).
///
/// Runs through [`crate::registry_add::run_add_command`], which installs the item and runs its
/// declared setups (`--non-interactive` / `-y` / `--answer` as in eve).
#[derive(Clone, Debug, Default)]
pub struct AddCliOptions {
    pub overwrite: bool,
    /// Run the item's declared setup again without reinstalling its files.
    pub skip_install: bool,
    /// Install the files without running the item's declared setup.
    pub skip_setup: bool,
    pub non_interactive: bool,
    pub yes: bool,
    pub answers: Vec<(String, serde_json::Value)>,
}

/// Maximum `registry search --limit` (`MAX_SEARCH_LIMIT`).
pub const MAX_SEARCH_LIMIT: usize = 100;

/// `parseSearchLimit`: a positive integer between 1 and [`MAX_SEARCH_LIMIT`].
pub fn parse_search_limit(value: &str) -> Result<usize, String> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("Expected a positive integer, received {value:?}."));
    }
    match value.parse::<usize>() {
        Ok(limit) if (1..=MAX_SEARCH_LIMIT).contains(&limit) => Ok(limit),
        _ => Err(format!(
            "Expected a limit between 1 and {MAX_SEARCH_LIMIT}, received {value:?}."
        )),
    }
}

pub async fn add(root: &str, item: String, options: AddCliOptions) -> anyhow::Result<i32> {
    if !options.answers.is_empty() && !options.non_interactive {
        eprintln!("--answer requires --non-interactive.");
        return Ok(1);
    }
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let (io, config, cargo_toml) = config_for(app_root).await?;
    let deps = crate::registry_add::DefaultAddDependencies {
        app_root: app_root.to_path_buf(),
        io,
        config,
        cargo_toml,
    };
    let options = crate::registry_add::AddCommandOptions {
        skip_install: options.skip_install,
        overwrite: options.overwrite,
        skip_setup: options.skip_setup,
        yes: options.yes,
        non_interactive: options.non_interactive,
        answers: adam_setup::setup_answers::collect_setup_answers(options.answers),
        setup_authorized: false,
    };
    Ok(crate::registry_add::run_add_command(
        &crate::registry_add::StdioLogger,
        &item,
        &options,
        &deps,
    )
    .await)
}

pub async fn registry_add_mapping(root: &str, mappings: Vec<String>) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let io = RealIo::new();
    let cargo_toml = app_root.join("Cargo.toml");
    Ok(run_registry_add_command(&StdioLogger, &io, &cargo_toml, &mappings).await)
}

/// `runRegistryAddCommand`: adds namespace mappings to the project's `Cargo.toml`
/// (`[package.metadata.adam.registries]`, eve's `package.json` `registries`).
pub async fn run_registry_add_command(
    logger: &dyn AddLogger,
    io: &dyn Io,
    cargo_toml: &Path,
    mappings: &[String],
) -> i32 {
    match add_registry_mappings(io, cargo_toml, mappings).await {
        Ok(result) => {
            for namespace in &result.added {
                logger.log(&format!("Added {namespace} to Cargo.toml."));
            }
            for namespace in &result.skipped_existing {
                logger.log(&format!("{namespace} is already mapped; skipped."));
            }
            for namespace in &result.skipped_built_in {
                logger.log(&format!("{namespace} is built in; skipped."));
            }
            0
        }
        Err(error) => {
            logger.error(&error.to_string());
            1
        }
    }
}

pub async fn registry_list(root: &str, source: Option<String>, json: bool) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let (io, config, _) = config_for(app_root).await?;
    Ok(run_registry_list_command(&StdioLogger, &io, &config, source.as_deref(), json).await)
}

pub async fn registry_search(
    root: &str,
    query: String,
    source: Option<String>,
    limit: usize,
    json: bool,
) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let (io, config, _) = config_for(app_root).await?;
    Ok(run_registry_search_command(
        &StdioLogger,
        &io,
        &config,
        &query,
        source.as_deref(),
        Some(limit),
        json,
    )
    .await)
}

/// eve `CATALOG_PAGE_SIZE`: `registry list` reads up to this many items per source.
pub const CATALOG_PAGE_SIZE: usize = 100;
/// eve `DEFAULT_SEARCH_LIMIT`.
pub const DEFAULT_SEARCH_LIMIT: usize = 10;

/// `runRegistryListCommand`: every configured source (or one), up to [`CATALOG_PAGE_SIZE`] items
/// each. Returns the exit code.
pub async fn run_registry_list_command(
    logger: &dyn AddLogger,
    io: &dyn Io,
    config: &RegistryConfig,
    source: Option<&str>,
    json: bool,
) -> i32 {
    browse_registry_items(logger, io, config, None, source, CATALOG_PAGE_SIZE, json).await
}

/// `runRegistrySearchCommand`: like [`run_registry_list_command`] with a query and a
/// [`DEFAULT_SEARCH_LIMIT`] per-source limit.
pub async fn run_registry_search_command(
    logger: &dyn AddLogger,
    io: &dyn Io,
    config: &RegistryConfig,
    query: &str,
    source: Option<&str>,
    limit: Option<usize>,
    json: bool,
) -> i32 {
    let limit = limit.unwrap_or(DEFAULT_SEARCH_LIMIT);
    browse_registry_items(logger, io, config, Some(query), source, limit, json).await
}

/// `registrySourceLabel`: the official catalog is `adam`, `@skills` is `skills.sh`.
/// `searchPresentationSections`: one labeled section per source that answered, in query order.
pub(crate) fn search_sections(
    result: &adam_registry::RegistryCatalogResult,
    official_base: &str,
) -> Vec<SearchSection> {
    result
        .source_totals
        .iter()
        .map(|(source, total)| SearchSection {
            label: registry_source_label(source, official_base),
            items: result
                .items
                .iter()
                .filter(|item| &item.source == source)
                .cloned()
                .collect(),
            total: *total,
        })
        .collect()
}

fn registry_source_label(source: &str, official_base: &str) -> String {
    if source == official_base {
        "adam".to_string()
    } else if source == adam_registry::address::SKILLS_REGISTRY {
        "skills.sh".to_string()
    } else {
        source.to_string()
    }
}

/// One search item in eve's search JSON shape (`RegistrySearchItem` plus official metadata).
fn search_item_json(
    item: &adam_registry::RegistryCatalogItem,
    result: &adam_registry::RegistryCatalogResult,
    official_base: &str,
) -> serde_json::Value {
    let registry = if item.source == official_base {
        format!("{official_base}/registry.json")
    } else {
        item.source.clone()
    };
    let mut object = serde_json::Map::new();
    object.insert("registry".into(), json!(registry));
    object.insert("name".into(), json!(item.name));
    if let Some(title) = &item.title {
        object.insert("title".into(), json!(title));
    }
    if let Some(description) = &item.description {
        object.insert("description".into(), json!(description));
    }
    if let Some(item_type) = &item.item_type {
        object.insert("type".into(), json!(item_type));
    }
    let add_argument = adam_registry::address::item_address(&item.address, official_base);
    object.insert("addCommandArgument".into(), json!(add_argument));
    if let Some(metadata) = result.metadata.get(&item.address)
        && let Ok(serde_json::Value::Object(metadata)) = serde_json::to_value(metadata)
    {
        object.extend(metadata);
    }
    serde_json::Value::Object(object)
}

/// `browseRegistryItems`: prints the sectioned search presentation (or eve's search JSON), then
/// one `source: message` line per failed source, which also fails the exit code.
async fn browse_registry_items(
    logger: &dyn AddLogger,
    io: &dyn Io,
    config: &RegistryConfig,
    query: Option<&str>,
    source: Option<&str>,
    limit: usize,
    json: bool,
) -> i32 {
    let result = match search(io, config, query, source, Some(limit)).await {
        Ok(result) => result,
        Err(error) => {
            logger.error(&error.to_string());
            return 1;
        }
    };
    let official_base = adam_registry::address::official_registry_base().unwrap_or_default();
    if json {
        let items: Vec<serde_json::Value> = result
            .items
            .iter()
            .map(|item| search_item_json(item, &result, &official_base))
            .collect();
        let mut output = json!({
            "items": items,
            "pagination": {
                "hasMore": result.items.len() < result.total,
                "limit": limit,
                "offset": 0,
                "total": result.total,
            },
        });
        if !result.errors.is_empty() {
            let errors: Vec<serde_json::Value> = result
                .errors
                .iter()
                .map(|error| json!({ "registry": error.registry, "message": error.message }))
                .collect();
            output["errors"] = json!(errors);
        }
        logger.log(&serde_json::to_string_pretty(&output).unwrap_or_default());
    } else if !result.source_totals.is_empty() {
        let sections = search_sections(&result, &official_base);
        logger.log(&format_search_results(query, &sections));
    }
    for error in &result.errors {
        logger.error(&format!("{}: {}", error.registry, error.message));
    }
    if result.errors.is_empty() { 0 } else { 1 }
}

pub async fn registry_show(root: &str, item: String, json: bool) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let (io, config, _) = config_for(app_root).await?;
    Ok(run_registry_view_command(&StdioLogger, &io, &config, &item, json).await)
}

/// `runRegistryViewCommand`: the planning-oriented item view, or the raw item with `--json`.
pub async fn run_registry_view_command(
    logger: &dyn AddLogger,
    io: &dyn Io,
    config: &RegistryConfig,
    item: &str,
    json: bool,
) -> i32 {
    match show(io, config, item).await {
        Ok(manifest) => {
            if json {
                logger.log(&serde_json::to_string_pretty(&manifest).unwrap_or_default());
            } else {
                logger.log(&registry_view_text(item, &manifest));
            }
            0
        }
        Err(error) => {
            logger.error(&error.to_string());
            1
        }
    }
}

#[cfg(test)]
mod tests;
