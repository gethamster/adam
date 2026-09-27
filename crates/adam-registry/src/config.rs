//! Registry namespace configuration, adam's analog of eve's `package.json#registries`
//! (`cli/commands/registry-project.ts`'s `readRegistryPackage`/`parseRegistries`/
//! `addRegistryMappings`), read from the agent crate's `Cargo.toml` under
//! `[package.metadata.adam.registries]`.
//!
//! `addWebRegistryTsconfig`/`prepareWebRegistryProject`/`assertCanInstallWebChat` are N/A: they
//! scaffold a Next.js `tsconfig.json` for eve's Web Chat channel, which has no adam/Rust
//! equivalent (adam channels are native Rust/axum per the plan's `adam-channel-*` crates).
//! adapted (`cli/commands/registry-project.test.ts`'s `addWebRegistryTsconfig` suite, for the
//! same reason): "adds the shadcn import alias while preserving JSONC"; "does not duplicate an
//! existing compatible alias"; "rejects an incompatible existing alias".
//!
//! `registry-project.integration.test.ts` has 2 cases: "reads registry mappings from an agent
//! workspace package" is ported (see `adam-cli`'s `registry_cmd::tests`); "leaves a fresh app for
//! the registry transaction to create" (`prepareWebRegistryProject`) is eve-only for the same
//! Next.js-`tsconfig.json`-scaffolding reason as the `addWebRegistryTsconfig` suite above.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::RegistryError;
use crate::io::Io;

/// Gets or inserts a subtable, returning a mutable reference to it.
fn ensure_subtable<'a>(
    table: &'a mut toml_edit::Table,
    key: &str,
) -> Result<&'a mut toml_edit::Table, RegistryError> {
    if !table.contains_key(key) {
        table.insert(key, toml_edit::Item::Table(toml_edit::Table::new()));
    }
    table[key]
        .as_table_mut()
        .ok_or_else(|| RegistryError::message(format!("`{key}` is not a table")))
}

/// One configured registry source: a bare URL template, or `{ url = "..." }`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RegistrySource {
    Url(String),
    Table { url: String },
}

impl RegistrySource {
    pub fn url(&self) -> &str {
        match self {
            RegistrySource::Url(url) => url,
            RegistrySource::Table { url } => url,
        }
    }
}

/// Registry namespace mappings read from `[package.metadata.adam.registries]`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegistryConfig {
    pub registries: BTreeMap<String, RegistrySource>,
}

/// Parses the `[package.metadata.adam.registries]` table out of Cargo.toml source. An absent
/// table parses as an empty config (mirrors eve's `value === undefined` → `{}`).
pub fn parse_registries(
    cargo_toml_path: &str,
    source: &str,
) -> Result<RegistryConfig, RegistryError> {
    let document: toml::Value = toml::from_str(source)
        .map_err(|error| RegistryError::message(format!("{cargo_toml_path}: {error}")))?;
    let Some(table) = document.get("package").and_then(|package| {
        package
            .get("metadata")
            .and_then(|metadata| metadata.get("adam"))
            .and_then(|adam| adam.get("registries"))
    }) else {
        return Ok(RegistryConfig::default());
    };
    let Some(table) = table.as_table() else {
        return Err(RegistryError::message(format!(
            "{cargo_toml_path} has an invalid registries field."
        )));
    };
    let mut registries = BTreeMap::new();
    for (namespace, value) in table {
        if !namespace.starts_with('@') {
            return Err(RegistryError::message(format!(
                "{cargo_toml_path} has an invalid registry entry for {namespace}."
            )));
        }
        let source = match value {
            toml::Value::String(url) => RegistrySource::Url(url.clone()),
            toml::Value::Table(inner) => match inner.get("url").and_then(toml::Value::as_str) {
                Some(url) => RegistrySource::Table {
                    url: url.to_string(),
                },
                None => {
                    return Err(RegistryError::message(format!(
                        "{cargo_toml_path} has an invalid registry entry for {namespace}."
                    )));
                }
            },
            _ => {
                return Err(RegistryError::message(format!(
                    "{cargo_toml_path} has an invalid registry entry for {namespace}."
                )));
            }
        };
        registries.insert(namespace.clone(), source);
    }
    Ok(RegistryConfig { registries })
}

/// Merges in adam's one built-in registry (`withBuiltInRegistries`). A user-configured `@skills`
/// entry overrides the built-in default, matching eve's object-spread precedence.
pub fn with_built_in_registries(config: RegistryConfig) -> RegistryConfig {
    let mut registries = BTreeMap::new();
    registries.insert(
        crate::address::SKILLS_REGISTRY.to_string(),
        RegistrySource::Url(crate::address::SKILLS_REGISTRY_URL_TEMPLATE.to_string()),
    );
    registries.extend(config.registries);
    RegistryConfig { registries }
}

/// Reads registry namespace mappings from an agent crate's Cargo.toml (`readRegistryConfig`).
pub async fn read_registry_config(
    io: &dyn Io,
    cargo_toml_path: &Path,
) -> Result<RegistryConfig, RegistryError> {
    let Some(bytes) = io.read_file(cargo_toml_path).await? else {
        return Err(RegistryError::message(format!(
            "Could not read {}",
            cargo_toml_path.display()
        )));
    };
    let source = String::from_utf8(bytes).map_err(|error| {
        RegistryError::message(format!("{}: {error}", cargo_toml_path.display()))
    })?;
    parse_registries(&cargo_toml_path.display().to_string(), &source)
}

/// Result of [`add_registry_mappings`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AddRegistryMappingsResult {
    pub added: Vec<String>,
    pub skipped_built_in: Vec<String>,
    pub skipped_existing: Vec<String>,
}

fn parse_registry_mapping(argument: &str) -> Result<(String, String), RegistryError> {
    let (namespace, url) = match argument.split_once('=') {
        Some((namespace, url)) => (namespace, url),
        None => (argument, ""),
    };
    if !namespace.starts_with('@') {
        return Err(RegistryError::message(format!(
            "Registry namespaces must start with @: {namespace}"
        )));
    }
    if !url.contains("{name}") {
        return Err(RegistryError::message(format!(
            "Pass a registry URL containing {{name}}, for example {namespace}=https://example.com/r/{{name}}.json."
        )));
    }
    Ok((namespace.to_string(), url.to_string()))
}

/// Adds explicit registry namespace mappings to `[package.metadata.adam.registries]`
/// (`addRegistryMappings`). `@skills` is adam's only built-in namespace and is always skipped;
/// there is no adam analog of eve's `@shadcn` built-in.
pub async fn add_registry_mappings(
    io: &dyn Io,
    cargo_toml_path: &Path,
    mappings: &[String],
) -> Result<AddRegistryMappingsResult, RegistryError> {
    if mappings.is_empty() {
        return Err(RegistryError::message("Pass at least one registry to add."));
    }
    let parsed: Vec<(String, String)> = mappings
        .iter()
        .map(|argument| parse_registry_mapping(argument))
        .collect::<Result<_, _>>()?;

    let Some(bytes) = io.read_file(cargo_toml_path).await? else {
        return Err(RegistryError::message(format!(
            "Could not read {}",
            cargo_toml_path.display()
        )));
    };
    let source = String::from_utf8(bytes).map_err(|error| {
        RegistryError::message(format!("{}: {error}", cargo_toml_path.display()))
    })?;
    let mut document: toml_edit::DocumentMut = source.parse().map_err(|error| {
        RegistryError::message(format!("{}: {error}", cargo_toml_path.display()))
    })?;

    let mut result = AddRegistryMappingsResult::default();
    // Chained `document["a"]["b"]["c"]` indexing does not auto-vivify missing intermediate tables
    // in toml_edit (each missing level reads back a non-inserted phantom `Item::None`), so each
    // level is created explicitly instead.
    let package = ensure_subtable(document.as_table_mut(), "package")?;
    let metadata = ensure_subtable(package, "metadata")?;
    let adam = ensure_subtable(metadata, "adam")?;
    let registries_table = ensure_subtable(adam, "registries")?;

    for (namespace, url) in parsed {
        if namespace == crate::address::SKILLS_REGISTRY {
            result.skipped_built_in.push(namespace);
        } else if registries_table.contains_key(&namespace) {
            result.skipped_existing.push(namespace);
        } else {
            registries_table[&namespace] = toml_edit::value(url);
            result.added.push(namespace);
        }
    }

    if !result.added.is_empty() {
        io.write_file(cargo_toml_path, document.to_string().as_bytes())
            .await?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FakeIo;

    #[test]
    fn parses_an_empty_config_when_the_table_is_absent() {
        let config = parse_registries("Cargo.toml", "[package]\nname = \"x\"\n").unwrap();
        assert!(config.registries.is_empty());
    }

    #[test]
    fn parses_bare_and_table_sources() {
        let source = r#"
[package]
name = "x"
[package.metadata.adam.registries]
"@acme" = "https://example.com/r/{name}.json"
"@other" = { url = "https://other.example.com/r/{name}.json" }
"#;
        let config = parse_registries("Cargo.toml", source).unwrap();
        assert_eq!(
            config.registries.get("@acme").unwrap().url(),
            "https://example.com/r/{name}.json"
        );
        assert_eq!(
            config.registries.get("@other").unwrap().url(),
            "https://other.example.com/r/{name}.json"
        );
    }

    #[test]
    fn rejects_a_namespace_that_does_not_start_with_at() {
        let source = "[package.metadata.adam.registries]\nacme = \"https://example.com\"\n";
        assert!(parse_registries("Cargo.toml", source).is_err());
    }

    #[tokio::test]
    async fn adds_mappings_and_skips_built_in_and_existing() {
        let io = FakeIo::new();
        let path = Path::new("Cargo.toml");
        io.seed_file(
            path,
            "[package]\nname = \"x\"\n[package.metadata.adam.registries]\n\"@existing\" = \"https://e.com/{name}.json\"\n",
        );
        let result = add_registry_mappings(
            &io,
            path,
            &[
                "@skills=https://skills.example.com/{name}.json".to_string(),
                "@existing=https://e.com/{name}.json".to_string(),
                "@new=https://new.example.com/{name}.json".to_string(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(result.skipped_built_in, vec!["@skills"]);
        assert_eq!(result.skipped_existing, vec!["@existing"]);
        assert_eq!(result.added, vec!["@new"]);

        let config = read_registry_config(&io, path).await.unwrap();
        assert_eq!(
            config.registries.get("@new").unwrap().url(),
            "https://new.example.com/{name}.json"
        );
    }

    #[test]
    fn rejects_a_mapping_without_the_name_placeholder() {
        assert!(parse_registry_mapping("@acme=https://example.com/r").is_err());
        assert!(parse_registry_mapping("acme=https://example.com/{name}").is_err());
    }

    #[tokio::test]
    async fn adds_a_mapping_when_no_metadata_table_exists_yet() {
        let io = FakeIo::new();
        let path = Path::new("Cargo.toml");
        io.seed_file(path, "[package]\nname = \"x\"\nversion = \"0.1.0\"\n");
        let result = add_registry_mappings(
            &io,
            path,
            &["@new=https://new.example.com/{name}.json".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(result.added, vec!["@new"]);
        let config = read_registry_config(&io, path).await.unwrap();
        assert_eq!(
            config.registries.get("@new").unwrap().url(),
            "https://new.example.com/{name}.json"
        );
    }
}
