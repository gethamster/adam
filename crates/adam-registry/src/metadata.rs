//! Port of `cli/commands/registry-metadata.ts` (eve's `meta.eve` renamed `meta.adam`: adam's own
//! extension metadata nested under a registry item's `meta` object).
//!
//! Ports `registry-metadata.test.ts`'s three cases: "parses official search metadata by item
//! name" -> `tests::parses_official_catalog_search_metadata`; "rejects malformed official catalog
//! items" -> `tests::rejects_malformed_official_catalog_items`; "returns undefined for values
//! that cannot be presented as manifests" -> the `not-an-object` assertion inside
//! `tests::parses_presentation_manifest_fields`.

use serde::{Deserialize, Serialize};

/// One setup command a registry item declares (`eve.<bin> <args...>` in eve; the caller — a future
/// `adam-cli` — is responsible for actually running it, see [`crate::add::AddOutcome`]).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistrySetupCommand {
    pub package: String,
    pub bin: String,
    #[serde(default)]
    pub args: Vec<String>,
}

/// `meta.adam.implementation`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Implementation {
    Native,
    ChatSdk,
}

/// adam-owned registry item metadata (`meta.adam`).
///
/// `install` is intentionally a raw JSON passthrough, not a typed struct: eve's
/// `install.pnpm.buildScripts` models pnpm's interactive "approve build scripts" gate, which cargo
/// has no equivalent for (cargo has no separate build-script-approval step; `build.rs` always
/// runs). The field is kept only so a manifest round-trips losslessly; adam-registry implements no
/// enforcement or prompting for it. This is a deliberate, documented scope cut.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AdamRegistryMetadata {
    /// A semver range against the host adam version (`semver::VersionReq`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub implementation: Option<Implementation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden: Option<bool>,
    /// Raw passthrough; see the struct doc comment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install: Option<serde_json::Value>,
    /// One setup command or a list of them; eve still accepts the legacy singular object form
    /// (`registry.test.ts` "accepts a legacy singular setup command").
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_setup_commands"
    )]
    pub setup: Option<Vec<RegistrySetupCommand>>,
}

fn deserialize_setup_commands<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<RegistrySetupCommand>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        Many(Vec<RegistrySetupCommand>),
        One(RegistrySetupCommand),
    }
    Ok(
        Option::<OneOrMany>::deserialize(deserializer)?.map(|value| match value {
            OneOrMany::Many(commands) => commands,
            OneOrMany::One(command) => vec![command],
        }),
    )
}

/// The subset of [`AdamRegistryMetadata`] surfaced by catalog search results.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegistrySearchMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub implementation: Option<Implementation>,
}

fn parse_adam_metadata(meta: &serde_json::Value) -> Option<AdamRegistryMetadata> {
    let adam = meta.get("adam")?;
    serde_json::from_value(adam.clone()).ok()
}

/// Parses adam-owned metadata from a registry item manifest (`eveMetadataFromRegistryItem` →
/// `adam_metadata_from_registry_item`).
pub fn adam_metadata_from_registry_item(
    item: &crate::item::RegistryItem,
) -> Option<AdamRegistryMetadata> {
    item.meta.as_ref().and_then(parse_adam_metadata)
}

/// Extracts search metadata from the eve-owned official registry catalog
/// (`parseOfficialRegistrySearchMetadata`). Errors, rather than silently skipping the item, when a
/// catalog item's `name` is missing, empty, or not a string — eve's zod schema (`z.string().min(1)`)
/// throws in the same case, a real parity divergence from an earlier `continue`-past-it version of
/// this function found while porting `registry-metadata.test.ts`'s "rejects malformed official
/// catalog items".
pub fn parse_official_registry_search_metadata(
    input: &serde_json::Value,
) -> Result<std::collections::BTreeMap<String, RegistrySearchMetadata>, crate::error::RegistryError>
{
    let mut out = std::collections::BTreeMap::new();
    let Some(items) = input.get("items").and_then(serde_json::Value::as_array) else {
        return Ok(out);
    };
    for item in items {
        let name = item
            .get("name")
            .and_then(serde_json::Value::as_str)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                crate::error::RegistryError::message(
                    "official registry catalog item has a missing, empty, or non-string \"name\"",
                )
            })?;
        let Some(meta) = item.get("meta").and_then(parse_adam_metadata) else {
            continue;
        };
        if meta.docs.is_some() || meta.hidden.is_some() || meta.implementation.is_some() {
            out.insert(
                name.to_string(),
                RegistrySearchMetadata {
                    docs: meta.docs,
                    hidden: meta.hidden,
                    implementation: meta.implementation,
                },
            );
        }
    }
    Ok(out)
}

/// The fields used by the human-readable registry item view (`RegistryPresentationManifestSchema`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RegistryPresentationManifest {
    pub title: Option<String>,
    pub description: Option<String>,
    pub dependencies: Vec<String>,
    pub file_targets: Vec<String>,
    pub metadata: Option<AdamRegistryMetadata>,
}

/// Parses the fields used by the human-readable registry item view
/// (`parseRegistryPresentationManifest`); `None` for a manifest that is not an object (mirrors
/// eve's `safeParse(...).data`, which never throws).
pub fn parse_registry_presentation_manifest(
    input: &serde_json::Value,
) -> Option<RegistryPresentationManifest> {
    let object = input.as_object()?;
    let title = object
        .get("title")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let description = object
        .get("description")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let dependencies = object
        .get("dependencies")
        .and_then(serde_json::Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let file_targets = object
        .get("files")
        .and_then(serde_json::Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(|file| file.get("target"))
                .filter_map(serde_json::Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let metadata = object.get("meta").and_then(parse_adam_metadata);
    Some(RegistryPresentationManifest {
        title,
        description,
        dependencies,
        file_targets,
        metadata,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accepts_a_legacy_singular_setup_command() {
        let item: crate::item::RegistryItem = serde_json::from_value(json!({
            "name": "channel/web",
            "type": "registry:item",
            "meta": {"adam": {"setup": {"package": "adam", "bin": "adam", "args": ["integration", "setup", "web"]}}}
        }))
        .unwrap();
        let setup = adam_metadata_from_registry_item(&item)
            .and_then(|metadata| metadata.setup)
            .unwrap();
        assert_eq!(
            setup,
            vec![RegistrySetupCommand {
                package: "adam".to_string(),
                bin: "adam".to_string(),
                args: vec![
                    "integration".to_string(),
                    "setup".to_string(),
                    "web".to_string()
                ],
            }]
        );
    }

    #[test]
    fn parses_adam_metadata_from_a_registry_item() {
        let item: crate::item::RegistryItem = serde_json::from_value(json!({
            "name": "slack",
            "type": "registry:channel",
            "meta": {"adam": {"requires": ">=0.1.0", "implementation": "native", "hidden": true}}
        }))
        .unwrap();
        let metadata = adam_metadata_from_registry_item(&item).unwrap();
        assert_eq!(metadata.requires.as_deref(), Some(">=0.1.0"));
        assert_eq!(metadata.implementation, Some(Implementation::Native));
        assert_eq!(metadata.hidden, Some(true));
    }

    /// Ports eve `registry-metadata.test.ts` "parses official search metadata by item name".
    #[test]
    fn parses_official_catalog_search_metadata() {
        let catalog = json!({
            "items": [
                {"name": "slack", "meta": {"adam": {"implementation": "native"}}},
                {"name": "no-metadata"},
            ]
        });
        let metadata = parse_official_registry_search_metadata(&catalog).unwrap();
        assert_eq!(metadata.len(), 1);
        assert_eq!(
            metadata.get("slack").unwrap().implementation,
            Some(Implementation::Native)
        );
    }

    /// Ports eve `registry-metadata.test.ts` "rejects malformed official catalog items". Real
    /// parity bug found while porting: an earlier version of `parse_official_registry_search_metadata`
    /// silently `continue`d past an item with a non-string `name` instead of erroring like eve's
    /// zod `.parse()`.
    #[test]
    fn rejects_malformed_official_catalog_items() {
        assert!(
            parse_official_registry_search_metadata(&json!({"items": [{"name": 42}]})).is_err()
        );
    }

    #[test]
    fn parses_presentation_manifest_fields() {
        let manifest = parse_registry_presentation_manifest(&json!({
            "title": "Slack",
            "description": "Slack channel",
            "dependencies": ["adam-channel-slack@0.1"],
            "files": [{"target": "channels/slack.rs"}]
        }))
        .unwrap();
        assert_eq!(manifest.title.as_deref(), Some("Slack"));
        assert_eq!(manifest.file_targets, vec!["channels/slack.rs"]);

        // Ports eve `registry-metadata.test.ts` "returns undefined for values that cannot be
        // presented as manifests".
        assert!(parse_registry_presentation_manifest(&json!("not-an-object")).is_none());
    }
}
