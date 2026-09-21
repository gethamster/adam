//! `adam.toml [deploy]` — the link record (the adam replacement for
//! `.vercel/project.json`).
//!
//! `link` writes this table and every later box reads it, so the on-disk link
//! is the single source of truth exactly as it is in eve.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use toml_edit::{DocumentMut, Item, Table, value};

use crate::deploy::DeployTargetKind;
use crate::{SetupError, SetupResult};

/// The manifest file that carries the `[deploy]` table.
pub const MANIFEST_FILE_NAME: &str = "adam.toml";

/// Target-specific settings stored alongside the target kind.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployConfig {
    /// docker: the image tag to build and run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// fly: the Fly application name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
    /// fly: the primary region.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// ssh: `user@host`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// ssh: the port, when not 22.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// ssh / systemd: the remote install path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// systemd: the unit name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// The public URL the deployment serves, once known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// The whole `[deploy]` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployLink {
    pub target: DeployTargetKind,
    pub name: String,
    #[serde(flatten)]
    pub config: DeployConfig,
}

fn manifest_path(project_root: &Path) -> PathBuf {
    project_root.join(MANIFEST_FILE_NAME)
}

fn read_document(project_root: &Path) -> SetupResult<Option<DocumentMut>> {
    let path = manifest_path(project_root);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(SetupError::io(format!("read {}", path.display()), error)),
    };
    let document = text.parse::<DocumentMut>().map_err(|error| {
        SetupError::message(format!("{} is not valid TOML: {error}", path.display()))
    })?;
    Ok(Some(document))
}

fn string_field(table: &Table, key: &str) -> Option<String> {
    table.get(key)?.as_str().map(str::to_string)
}

/// Reads the `[deploy]` table, or `None` when the directory is not linked.
pub fn read_deploy_link(project_root: &Path) -> SetupResult<Option<DeployLink>> {
    let Some(document) = read_document(project_root)? else {
        return Ok(None);
    };
    let Some(table) = document.get("deploy").and_then(Item::as_table) else {
        return Ok(None);
    };
    let Some(target) =
        string_field(table, "target").and_then(|slug| DeployTargetKind::from_slug(&slug))
    else {
        return Ok(None);
    };
    let Some(name) = string_field(table, "name") else {
        return Ok(None);
    };
    Ok(Some(DeployLink {
        target,
        name,
        config: DeployConfig {
            image: string_field(table, "image"),
            app: string_field(table, "app"),
            region: string_field(table, "region"),
            host: string_field(table, "host"),
            port: table
                .get("port")
                .and_then(toml_edit::Item::as_integer)
                .and_then(|port| u16::try_from(port).ok()),
            path: string_field(table, "path"),
            unit: string_field(table, "unit"),
            url: string_field(table, "url"),
        },
    }))
}

/// Writes (or rewrites) the `[deploy]` table, preserving every other key,
/// comment and formatting in `adam.toml`.
pub fn write_deploy_link(project_root: &Path, link: &DeployLink) -> SetupResult<()> {
    let path = manifest_path(project_root);
    let mut document = read_document(project_root)?.unwrap_or_default();
    let table = document
        .entry("deploy")
        .or_insert_with(|| Item::Table(Table::new()))
        .as_table_mut()
        .ok_or_else(|| SetupError::message("adam.toml [deploy] is not a table."))?;
    table["target"] = value(link.target.slug());
    table["name"] = value(link.name.as_str());
    let pairs: [(&str, Option<&String>); 6] = [
        ("image", link.config.image.as_ref()),
        ("app", link.config.app.as_ref()),
        ("region", link.config.region.as_ref()),
        ("host", link.config.host.as_ref()),
        ("path", link.config.path.as_ref()),
        ("unit", link.config.unit.as_ref()),
    ];
    for (key, entry) in pairs {
        match entry {
            Some(entry) => table[key] = value(entry.as_str()),
            None => {
                table.remove(key);
            }
        }
    }
    match link.config.port {
        Some(port) => table["port"] = value(i64::from(port)),
        None => {
            table.remove("port");
        }
    }
    match &link.config.url {
        Some(url) => table["url"] = value(url.as_str()),
        None => {
            table.remove("url");
        }
    }
    std::fs::write(&path, document.to_string())
        .map_err(|error| SetupError::io(format!("write {}", path.display()), error))
}

/// Removes the `[deploy]` table, leaving the rest of the manifest untouched.
pub fn clear_deploy_link(project_root: &Path) -> SetupResult<()> {
    let Some(mut document) = read_document(project_root)? else {
        return Ok(());
    };
    if document.remove("deploy").is_none() {
        return Ok(());
    }
    let path = manifest_path(project_root);
    std::fs::write(&path, document.to_string())
        .map_err(|error| SetupError::io(format!("write {}", path.display()), error))
}
