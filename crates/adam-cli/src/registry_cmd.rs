//! `adam add` + `adam registry search|list|view|add` (`cli/commands/registry.ts`), wired
//! to `adam-registry`.

use std::path::Path;

use adam_registry::{
    RealIo, RegistryConfig, add_registry_mappings, list, read_registry_config, search, show,
};
use anyhow::Context;
use serde_json::json;

use crate::project::resolve_project;
use crate::ui::{Theme, Tone, render_tagged_line};

async fn config_for(
    app_root: &Path,
) -> anyhow::Result<(RealIo, RegistryConfig, std::path::PathBuf)> {
    let io = RealIo::new();
    let cargo_toml = app_root.join("Cargo.toml");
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
    let theme = Theme::detect();
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let io = RealIo::new();
    let cargo_toml = app_root.join("Cargo.toml");
    match add_registry_mappings(&io, &cargo_toml, &mappings).await {
        Ok(result) => {
            for namespace in &result.added {
                println!(
                    "{}",
                    render_tagged_line(
                        &theme,
                        "registry",
                        Tone::Success,
                        &format!("added {namespace}")
                    )
                );
            }
            for namespace in &result.skipped_existing {
                println!("  {namespace} already mapped; skipped.");
            }
            for namespace in &result.skipped_built_in {
                println!("  {namespace} is built in; skipped.");
            }
            Ok(0)
        }
        Err(error) => {
            eprintln!("{error}");
            Ok(1)
        }
    }
}

pub async fn registry_list(root: &str, source: Option<String>, json: bool) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let (io, config, _) = config_for(app_root).await?;
    let result = list(&io, &config, source.as_deref())
        .await
        .context("registry list failed")?;
    print_catalog(&result.items, json)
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
    let result = search(&io, &config, Some(&query), source.as_deref(), Some(limit))
        .await
        .context("registry search failed")?;
    print_catalog(&result.items, json)
}

fn print_catalog(items: &[adam_registry::RegistryCatalogItem], json: bool) -> anyhow::Result<i32> {
    if json {
        let value: Vec<_> = items
            .iter()
            .map(|item| {
                json!({
                    "address": item.address,
                    "name": item.name,
                    "title": item.title,
                    "type": item.item_type,
                    "description": item.description,
                    "source": item.source,
                })
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }
    let theme = Theme::detect();
    if items.is_empty() {
        println!("No registry items found.");
        return Ok(0);
    }
    for item in items {
        println!(
            "{}",
            render_tagged_line(
                &theme,
                "registry",
                Tone::Info,
                &format!(
                    "{} — {}",
                    item.name,
                    item.description.clone().unwrap_or_default()
                )
            )
        );
    }
    Ok(0)
}

pub async fn registry_show(root: &str, item: String, json: bool) -> anyhow::Result<i32> {
    let _ = json; // The item manifest is inherently structured; always printed as JSON.
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let (io, config, _) = config_for(app_root).await?;
    match show(&io, &config, &item).await {
        Ok(manifest) => {
            println!("{}", serde_json::to_string_pretty(&manifest)?);
            Ok(0)
        }
        Err(error) => {
            eprintln!("{error}");
            Ok(1)
        }
    }
}
