//! Rust port of shadcn's `addRegistryItems` package.json dependency merge: adds registry item
//! dependencies to the target agent crate's `Cargo.toml` `[dependencies]` table using `toml_edit`
//! so existing formatting and comments survive.

use thiserror::Error;
use toml_edit::{DocumentMut, InlineTable, Item, Value};

/// Errors editing a `Cargo.toml` document.
#[derive(Debug, Error)]
pub enum DependencyEditError {
    #[error("{0}")]
    Parse(#[from] toml_edit::TomlError),
    #[error("[dependencies] is not a table")]
    NotATable,
}

/// One dependency a registry item declares, parsed from an eve-registry-item-style string
/// (`"serde"`, `"serde@1.0"`) or a richer spec the item's manifest supplies directly.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DependencySpec {
    pub name: String,
    pub version: Option<String>,
    pub features: Vec<String>,
}

impl DependencySpec {
    /// Parses `"name"` or `"name@version"`.
    pub fn parse(spec: &str) -> Self {
        match spec.rsplit_once('@') {
            Some((name, version)) if !name.is_empty() && !version.is_empty() => Self {
                name: name.to_string(),
                version: Some(version.to_string()),
                features: vec![],
            },
            _ => Self {
                name: spec.to_string(),
                version: None,
                features: vec![],
            },
        }
    }

    fn to_item(&self) -> Item {
        if self.features.is_empty() {
            match &self.version {
                Some(version) => Item::Value(Value::from(version.as_str())),
                // No version pin: `{ workspace = true }`-free bare table isn't meaningful for an
                // unpinned crate, so fall back to the wildcard cargo accepts.
                None => Item::Value(Value::from("*")),
            }
        } else {
            let mut table = InlineTable::new();
            if let Some(version) = &self.version {
                table.insert("version", Value::from(version.as_str()));
            }
            let mut features = toml_edit::Array::new();
            for feature in &self.features {
                features.push(feature.as_str());
            }
            table.insert("features", Value::Array(features));
            Item::Value(Value::InlineTable(table))
        }
    }
}

/// Adds dependencies to `[dependencies]`, skipping any name already present so an existing pin is
/// never clobbered or downgraded (loosely mirrors shadcn's "don't downgrade/duplicate" behavior:
/// adam-registry's exact merge rule is "first write wins" — a dependency already declared, at any
/// version or as a workspace/path/git dependency, is left untouched).
pub fn add_dependencies(
    cargo_toml_source: &str,
    deps: &[DependencySpec],
) -> Result<String, DependencyEditError> {
    let mut document: DocumentMut = cargo_toml_source.parse()?;
    let dependencies = document["dependencies"].or_insert(Item::Table(toml_edit::Table::new()));
    let dependencies = dependencies
        .as_table_mut()
        .ok_or(DependencyEditError::NotATable)?;
    let adam_source = adam_crate_source(dependencies);
    for dep in deps {
        if !dependencies.contains_key(&dep.name) {
            let item = adam_source
                .as_ref()
                .and_then(|source| source.item_for(dep))
                .unwrap_or_else(|| dep.to_item());
            dependencies[&dep.name] = item;
        }
    }
    Ok(document.to_string())
}

/// Where the project's `adam` dependency comes from, when that is not a registry version: adam
/// crates are distributed as git dependencies pinned to a release tag (or path dependencies on a
/// local checkout), not through crates.io, so another adam crate a registry item needs
/// (`adam-channel-slack`, ...) must come from the same place.
enum AdamCrateSource {
    /// `{ git = ..., tag|rev|branch = ... }`: every key except `version`/`features`/`package`.
    Git(Vec<(String, Value)>),
    /// `{ path = "<checkout>/crates/adam" }`: the directory holding the adam crates.
    Path(String),
}

fn adam_crate_source(dependencies: &toml_edit::Table) -> Option<AdamCrateSource> {
    let adam = dependencies.get("adam")?;
    let table = adam.as_inline_table().map(|table| {
        table
            .iter()
            .map(|(key, value)| (key.to_string(), value.clone()))
            .collect::<Vec<_>>()
    });
    let table = table.or_else(|| {
        adam.as_table().map(|table| {
            table
                .iter()
                .filter_map(|(key, item)| Some((key.to_string(), item.as_value()?.clone())))
                .collect()
        })
    })?;
    let get = |name: &str| table.iter().find(|(key, _)| key == name).map(|(_, v)| v);
    if get("git").is_some() {
        return Some(AdamCrateSource::Git(
            table
                .iter()
                .filter(|(key, _)| !matches!(key.as_str(), "version" | "features" | "package"))
                .map(|(key, value)| {
                    let mut value = value.clone();
                    value.decor_mut().clear();
                    (key.clone(), value)
                })
                .collect(),
        ));
    }
    let path = get("path")?.as_str()?;
    let crates_dir = path.trim_end_matches('/').strip_suffix("/adam")?;
    Some(AdamCrateSource::Path(crates_dir.to_string()))
}

impl AdamCrateSource {
    fn item_for(&self, dep: &DependencySpec) -> Option<Item> {
        if !dep.name.starts_with("adam-") {
            return None;
        }
        let mut table = InlineTable::new();
        match self {
            Self::Git(entries) => {
                for (key, value) in entries {
                    table.insert(key, value.clone());
                }
            }
            Self::Path(crates_dir) => {
                table.insert("path", Value::from(format!("{crates_dir}/{}", dep.name)));
            }
        }
        if !dep.features.is_empty() {
            let mut features = toml_edit::Array::new();
            for feature in &dep.features {
                features.push(feature.as_str());
            }
            table.insert("features", Value::Array(features));
        }
        table.fmt();
        Some(Item::Value(Value::InlineTable(table)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adam_crates_follow_the_projects_git_tag() {
        let source = "[dependencies]\nadam = { git = \"https://github.com/gethamster/adam\", tag = \"v0.3.0\" }\n";
        let updated = add_dependencies(
            source,
            &[
                DependencySpec::parse("adam-channel-slack@0.3"),
                DependencySpec::parse("serde@1"),
            ],
        )
        .unwrap();
        assert!(
            updated.contains(
                "adam-channel-slack = { git = \"https://github.com/gethamster/adam\", tag = \"v0.3.0\" }"
            ),
            "{updated}"
        );
        assert!(updated.contains("serde = \"1\""), "{updated}");
    }

    #[test]
    fn adam_crates_follow_a_local_checkout() {
        let source = "[dependencies]\nadam = { path = \"/checkout/crates/adam\" }\n";
        let updated =
            add_dependencies(source, &[DependencySpec::parse("adam-channel-slack")]).unwrap();
        assert!(
            updated.contains(
                "adam-channel-slack = { path = \"/checkout/crates/adam-channel-slack\" }"
            ),
            "{updated}"
        );
    }

    #[test]
    fn parses_bare_and_versioned_specs() {
        assert_eq!(
            DependencySpec::parse("serde"),
            DependencySpec {
                name: "serde".into(),
                version: None,
                features: vec![]
            }
        );
        assert_eq!(
            DependencySpec::parse("serde@1.0"),
            DependencySpec {
                name: "serde".into(),
                version: Some("1.0".into()),
                features: vec![]
            }
        );
    }

    #[test]
    fn adds_new_dependencies_and_preserves_formatting() {
        let source = "[package]\nname = \"x\"\n\n[dependencies]\n# keep me\nserde = \"1\"\n";
        let updated = add_dependencies(
            source,
            &[
                DependencySpec::parse("serde@2"),
                DependencySpec::parse("tokio@1"),
            ],
        )
        .unwrap();
        assert!(updated.contains("# keep me"));
        assert!(updated.contains("serde = \"1\""));
        assert!(!updated.contains("serde = \"2\""));
        assert!(updated.contains("tokio = \"1\""));
    }

    #[test]
    fn adds_a_dependencies_table_when_missing() {
        let updated = add_dependencies(
            "[package]\nname = \"x\"\n",
            &[DependencySpec::parse("serde")],
        )
        .unwrap();
        assert!(updated.contains("[dependencies]"));
        assert!(updated.contains("serde = \"*\""));
    }

    #[test]
    fn writes_features_as_an_inline_table() {
        let spec = DependencySpec {
            name: "tokio".into(),
            version: Some("1".into()),
            features: vec!["rt".into(), "macros".into()],
        };
        let updated = add_dependencies("[package]\nname = \"x\"\n", &[spec]).unwrap();
        assert!(updated.contains("tokio = { version = \"1\", features = [\"rt\", \"macros\"] }"));
    }
}
