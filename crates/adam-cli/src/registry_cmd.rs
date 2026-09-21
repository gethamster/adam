//! `adam add` + `adam registry search|list|show|add-mapping` (`cli/commands/registry.ts`), wired
//! to `adam-registry`.

use std::path::Path;

use adam_registry::{
    AddOptions, RealIo, RegistryConfig, add_item, add_registry_mappings, list,
    read_registry_config, search, show,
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

pub async fn add(root: &str, item: Option<String>, overwrite: bool) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let Some(item) = item else {
        eprintln!("Pass an item to install, e.g. `adam add channel/slack`.");
        return Ok(1);
    };
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let (io, config, cargo_toml) = config_for(app_root).await?;
    match add_item(
        &io,
        &config,
        app_root,
        &cargo_toml,
        &item,
        AddOptions {
            overwrite,
            host_adam_version: env!("CARGO_PKG_VERSION").to_string(),
        },
    )
    .await
    {
        Ok(outcome) => {
            println!(
                "{}",
                render_tagged_line(
                    &theme,
                    "add",
                    Tone::Success,
                    &format!(
                        "installed {item} ({} file(s))",
                        outcome.installed_files.len()
                    )
                )
            );
            for setup in &outcome.declared_setups {
                println!("  setup: {setup:?}");
            }
            Ok(0)
        }
        Err(error) => {
            eprintln!("{error}");
            Ok(1)
        }
    }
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
