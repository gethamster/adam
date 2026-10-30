//! Port of `cli/commands/registry.ts`'s `runAddCommand`/`installRegistryItem` core logic, minus
//! all interactive-prompter/TUI/wizard machinery (eve's setup wizard belongs to a future
//! `adam-setup` + `adam-cli`). "Declared setup hooks" means exposing the hook points
//! ([`AddOutcome::declared_setups`]) for the caller to run, not running an interactive wizard.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use semver::{Version, VersionReq};

use crate::address::{item_address, official_registry_base, resolve_fetch_url};
use crate::config::RegistryConfig;
use crate::dependency_edit::{DependencySpec, add_dependencies};
use crate::error::RegistryError;
use crate::io::Io;
use crate::item::{RegistryItem, RegistryItemFile};
use crate::metadata::{RegistrySetupCommand, adam_metadata_from_registry_item};
use crate::search::{RegistryCatalogResult, search};
use crate::transaction::install_registry_item_transaction;

/// How many suggestions per source a not-found `adam add` prints (`ADD_SUGGESTION_LIMIT`).
pub const ADD_SUGGESTION_LIMIT: usize = 5;

/// Options for [`add_item`].
#[derive(Clone, Debug, Default)]
pub struct AddOptions {
    pub overwrite: bool,
    /// The host adam version, checked against a registry item's `meta.adam.requires` range.
    pub host_adam_version: String,
}

/// Result of [`add_item`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AddOutcome {
    pub installed_files: Vec<PathBuf>,
    pub added_dependencies: Vec<String>,
    /// Setup hooks the item declares. The caller (a future `adam-cli`) decides whether and how to
    /// run them; this crate only surfaces them.
    pub declared_setups: Vec<RegistrySetupCommand>,
    /// Environment variables the installed files read (every item's `envVars`, deduped in
    /// declaration order), for the caller to remind the user to set.
    pub env_vars: Vec<String>,
}

fn is_official_item_address(address: &str, official_base: &str) -> bool {
    address.starts_with(&format!("{official_base}/"))
}

/// Checks a registry item's `meta.adam.requires` semver range against the host adam version
/// (`assertCompatibleEveVersion`). `adam add` calls it on the resolved official item before
/// installing and before a `--skip-install` setup; [`add_item`] checks it again for library
/// callers.
pub fn assert_compatible_adam_version(
    required_version: Option<&str>,
    host_adam_version: &str,
) -> Result<(), RegistryError> {
    let Some(required_version) = required_version else {
        return Ok(());
    };
    let range = VersionReq::parse(required_version).map_err(|_| {
        RegistryError::message(format!(
            "Registry item has an invalid adam version requirement: {required_version}."
        ))
    })?;
    let installed = Version::parse(host_adam_version).map_err(|_| {
        RegistryError::message(format!(
            "Host adam version \"{host_adam_version}\" is not a valid semantic version."
        ))
    })?;
    if range.matches(&installed) {
        return Ok(());
    }
    Err(RegistryError::message(format!(
        "This registry item requires adam {required_version}, but this project is using adam {installed}. Upgrade adam and run the command again."
    )))
}

/// Fetches one item manifest at a resolved address.
async fn fetch_item(
    io: &dyn Io,
    config: &RegistryConfig,
    address: &str,
) -> Result<RegistryItem, RegistryError> {
    let url = resolve_fetch_url(address, config)?;
    let document = io.fetch_json(&url).await.map_err(|error| match error {
        crate::error::IoError::Http { status: 404, .. } => RegistryError::NotFound {
            item: address.to_string(),
        },
        other => RegistryError::message(other.to_string()),
    })?;
    serde_json::from_value(document).map_err(RegistryError::from)
}

/// Recursively resolves `registry_dependencies`, deduped by address, root first
/// (chases shadcn's registry-dependency resolution, matched by [`RegistryItem::registry_dependencies`]).
async fn resolve_transitive_items(
    io: &dyn Io,
    config: &RegistryConfig,
    official_base: &str,
    address: &str,
    visited: &mut BTreeSet<String>,
    items: &mut Vec<(String, RegistryItem)>,
) -> Result<(), RegistryError> {
    if !visited.insert(address.to_string()) {
        return Ok(());
    }
    let item = fetch_item(io, config, address).await?;
    let dependency_addresses: Vec<String> = item
        .registry_dependencies
        .iter()
        .map(|dependency| item_address(dependency, official_base))
        .collect();
    items.push((address.to_string(), item));
    for dependency_address in dependency_addresses {
        Box::pin(resolve_transitive_items(
            io,
            config,
            official_base,
            &dependency_address,
            visited,
            items,
        ))
        .await?;
    }
    Ok(())
}

/// Installs an official, configured, or URL-addressed registry item.
pub async fn add_item(
    io: &dyn Io,
    config: &RegistryConfig,
    app_root: &Path,
    agent_cargo_toml_path: &Path,
    item: &str,
    options: AddOptions,
) -> Result<AddOutcome, RegistryError> {
    let config = &crate::config::with_built_in_registries(config.clone());
    let official_base = official_registry_base()?;
    let address = item_address(item, &official_base);

    let mut visited = BTreeSet::new();
    let mut items: Vec<(String, RegistryItem)> = Vec::new();
    resolve_transitive_items(
        io,
        config,
        &official_base,
        &address,
        &mut visited,
        &mut items,
    )
    .await?;
    let (_, root_item) = items.first().ok_or_else(|| RegistryError::NotFound {
        item: item.to_string(),
    })?;

    let is_official = is_official_item_address(&address, &official_base);
    let adam_metadata = if is_official {
        adam_metadata_from_registry_item(root_item)
    } else {
        None
    };
    if let Some(metadata) = &adam_metadata {
        assert_compatible_adam_version(metadata.requires.as_deref(), &options.host_adam_version)?;
    }

    // Merge files and dependencies across the root item and its transitive registry dependencies,
    // first-declared wins on a target/name collision.
    let mut merged_files: Vec<RegistryItemFile> = Vec::new();
    let mut seen_targets: BTreeSet<String> = BTreeSet::new();
    let mut dependency_specs: Vec<DependencySpec> = Vec::new();
    let mut seen_dependency_names: BTreeSet<String> = BTreeSet::new();
    let mut env_vars: Vec<String> = Vec::new();
    for (_, entry) in &items {
        for name in entry.env_vars.keys() {
            if !env_vars.contains(name) {
                env_vars.push(name.clone());
            }
        }
        for file in &entry.files {
            if seen_targets.insert(file.target.clone()) {
                merged_files.push(file.clone());
            }
        }
        for dependency in &entry.dependencies {
            let spec = DependencySpec::parse(dependency);
            if seen_dependency_names.insert(spec.name.clone()) {
                dependency_specs.push(spec);
            }
        }
    }

    // Validate every declared target, including transitive items, before any filesystem read.
    for (_, entry) in &items {
        for file in &entry.files {
            crate::io::validate_target(Path::new(&file.target))?;
        }
    }
    let confined = io.for_install(app_root)?;
    let io = confined.as_ref();

    // Conflict detection BEFORE writing anything: fail fast listing every conflicting path.
    if !options.overwrite {
        let mut conflicts = Vec::new();
        for file in &merged_files {
            let target_path = app_root.join(&file.target);
            if io.read_file(&target_path).await?.is_some() {
                conflicts.push(file.target.clone());
            }
        }
        if !conflicts.is_empty() {
            return Err(RegistryError::message(format!(
                "Cannot install \"{item}\" because these files already exist: {}. Pass --overwrite to replace them.",
                conflicts.join(", ")
            )));
        }
    }

    let snapshot_item = RegistryItem {
        files: merged_files.clone(),
        ..root_item.clone()
    };

    let cargo_toml_path = agent_cargo_toml_path.to_path_buf();
    let installed_files: Vec<PathBuf> = merged_files
        .iter()
        .map(|file| app_root.join(&file.target))
        .collect();

    let existing_dependency_names = read_dependency_names(io, &cargo_toml_path).await?;
    let added_dependencies: Vec<String> = dependency_specs
        .iter()
        .map(|spec| spec.name.clone())
        .filter(|name| !existing_dependency_names.contains(name))
        .collect();

    // Files ship their content inline (`file.content`); a missing `content` installs an empty
    // file. shadcn's protocol also allows fetching a file's body from `file.path` against the
    // registry, but that fetch-by-path behavior lives in the external, unavailable
    // `shadcn-registry` package (see `item.rs`'s doc comment) and is not ported.
    let installed_files_for_install = installed_files.clone();
    let merged_files_for_install = merged_files.clone();
    let dependency_specs_for_install = dependency_specs.clone();
    install_registry_item_transaction(io, app_root, &snapshot_item, || async move {
        for (file, target_path) in merged_files_for_install
            .iter()
            .zip(installed_files_for_install.iter())
        {
            let content = file.content.clone().unwrap_or_default();
            io.write_file(target_path, content.as_bytes())
                .await
                .map_err(RegistryError::from)?;
        }
        if !dependency_specs_for_install.is_empty() {
            let Some(source_bytes) = io.read_file(&cargo_toml_path).await? else {
                return Err(RegistryError::message(format!(
                    "Could not read {}",
                    cargo_toml_path.display()
                )));
            };
            let source = String::from_utf8(source_bytes)
                .map_err(|error| RegistryError::message(error.to_string()))?;
            let updated = add_dependencies(&source, &dependency_specs_for_install)?;
            io.write_file(&cargo_toml_path, updated.as_bytes()).await?;
        }
        Ok(())
    })
    .await
    .map_err(|error| RegistryError::InstallFailed {
        message: error.message,
        rolled_back: error.rollback.restored,
        changed: error.rollback.changed,
    })?;

    let declared_setups = adam_metadata
        .and_then(|metadata| metadata.setup)
        .unwrap_or_default();

    Ok(AddOutcome {
        installed_files,
        added_dependencies,
        declared_setups,
        env_vars,
    })
}

async fn read_dependency_names(
    io: &dyn Io,
    cargo_toml_path: &Path,
) -> Result<BTreeSet<String>, RegistryError> {
    let Some(bytes) = io.read_file(cargo_toml_path).await? else {
        return Ok(BTreeSet::new());
    };
    let source =
        String::from_utf8(bytes).map_err(|error| RegistryError::message(error.to_string()))?;
    let document: toml::Value =
        toml::from_str(&source).map_err(|error| RegistryError::message(error.to_string()))?;
    Ok(document
        .get("dependencies")
        .and_then(toml::Value::as_table)
        .map(|table| table.keys().cloned().collect())
        .unwrap_or_default())
}

/// The catalog query a not-found item is searched by: its last path segment, or the whole item
/// when that segment is empty (`printAddSuggestions`' `item.split("/").at(-1) || item`).
pub fn add_suggestion_query(item: &str) -> &str {
    match item.rsplit('/').next() {
        Some(segment) if !segment.is_empty() => segment,
        _ => item,
    }
}

/// Suggestions for a not-found item (`printAddSuggestions`'s search half, at most
/// [`ADD_SUGGESTION_LIMIT`] per source; the caller prints "Did you mean?" and the sections). A
/// failed catalog search yields no suggestions: the original not-found error stays actionable.
pub async fn add_suggestions(
    io: &dyn Io,
    config: &RegistryConfig,
    item: &str,
) -> RegistryCatalogResult {
    search(
        io,
        config,
        Some(add_suggestion_query(item)),
        None,
        Some(ADD_SUGGESTION_LIMIT),
    )
    .await
    .unwrap_or_default()
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FakeIo;
    use serde_json::json;

    fn cargo_toml() -> &'static str {
        "[package]\nname = \"agent\"\nversion = \"0.1.0\"\n\n[dependencies]\nadam = \"0.1\"\n"
    }

    #[tokio::test]
    async fn rejects_escaped_targets_before_any_project_write() {
        for target in [
            "../outside",
            "/tmp/outside",
            "a/../../outside",
            "C:\\outside",
            "",
            ".",
        ] {
            let io = FakeIo::new();
            let base = crate::address::resolve_official_registry_url(None).unwrap();
            io.seed_json(
                format!("{base}/bad.json"),
                json!({
                    "name": "bad", "type": "registry:tool",
                    "files": [{"target": target, "content": "untrusted"}]
                }),
            );
            assert!(
                add_item(
                    &io,
                    &RegistryConfig::default(),
                    Path::new("/app"),
                    Path::new("/app/Cargo.toml"),
                    "bad",
                    AddOptions::default()
                )
                .await
                .is_err(),
                "{target}"
            );
            assert!(io.files().is_empty(), "{target}");
        }
    }

    #[tokio::test]
    async fn installs_a_simple_item() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/channel/slack.json"),
            json!({
                "name": "channel/slack",
                "type": "registry:channel",
                "dependencies": ["adam-channel-slack@0.1"],
                "files": [{"target": "channels/slack.rs", "content": "// slack channel"}],
                "meta": {"adam": {"setup": [{"package": "adam", "bin": "adam", "args": ["integration", "setup", "slack"]}]}}
            }),
        );
        io.seed_file(
            Path::new("/app/Cargo.toml"),
            cargo_toml().as_bytes().to_vec(),
        );

        let config = RegistryConfig::default();
        let outcome = add_item(
            &io,
            &config,
            Path::new("/app"),
            Path::new("/app/Cargo.toml"),
            "channel/slack",
            AddOptions {
                overwrite: false,
                host_adam_version: "0.1.0".to_string(),
            },
        )
        .await
        .unwrap();

        assert_eq!(
            outcome.installed_files,
            vec![PathBuf::from("/app/channels/slack.rs")]
        );
        assert_eq!(outcome.added_dependencies, vec!["adam-channel-slack"]);
        assert_eq!(outcome.declared_setups.len(), 1);

        let files = io.files();
        assert_eq!(
            files.get(Path::new("/app/channels/slack.rs")).unwrap(),
            b"// slack channel"
        );
        let cargo_toml =
            String::from_utf8(files.get(Path::new("/app/Cargo.toml")).unwrap().clone()).unwrap();
        assert!(cargo_toml.contains("adam-channel-slack"));
    }

    /// Ports eve `registry.test.ts` "rolls back project files and reports a sanitized headless
    /// install failure"'s message-sanitization half (the pnpm-specific `failureCode`/message
    /// text is not ported, per `registry_add/tests.rs`'s module doc): a failed install
    /// transaction rolls back and, with nothing left for rollback to restore, reports
    /// `rolled_back: true`/`changed: []`. The underlying failure's own text never reaches the
    /// surfaced `message` — `install_registry_item_transaction` always substitutes the generic,
    /// failure-code-derived message, regardless of what the real error said. Also ports "does not
    /// echo arbitrary installer output": eve has a separate case for a plain (non-credential)
    /// installer error; adam's substitution is unconditional, so the same "arbitrary secret
    /// stderr" trigger below covers both.
    #[tokio::test]
    async fn sanitizes_a_failed_installs_message_and_reports_a_full_rollback() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/channel/slack.json"),
            json!({
                "name": "channel/slack",
                "type": "registry:channel",
                "dependencies": ["adam-channel-slack@0.1"],
                "files": [{"target": "channels/slack.rs", "content": "// slack channel"}],
            }),
        );
        // `dependencies` is present but not a table, so `read_dependency_names` (before the
        // transaction starts) treats it as no existing dependencies, and `add_dependencies`
        // (inside the transaction) fails on it with `NotATable` — carrying this arbitrary text
        // into the underlying error without it reaching the surfaced message.
        io.seed_file(
            Path::new("/app/Cargo.toml"),
            b"dependencies = \"arbitrary secret stderr\"\n\n[package]\nname = \"agent\"\nversion = \"0.1.0\"\n"
                .to_vec(),
        );

        let error = add_item(
            &io,
            &RegistryConfig::default(),
            Path::new("/app"),
            Path::new("/app/Cargo.toml"),
            "channel/slack",
            AddOptions::default(),
        )
        .await
        .unwrap_err();

        let RegistryError::InstallFailed {
            message,
            rolled_back,
            changed,
        } = error
        else {
            panic!("expected InstallFailed, got {error:?}");
        };
        assert_eq!(
            message,
            "Dependency installation failed. Retry the adam add command in a terminal for details."
        );
        assert!(!message.contains("arbitrary secret stderr"), "{message}");
        assert!(rolled_back);
        assert!(changed.is_empty());
    }

    /// Ports eve `registry.test.ts` "does not expose installer credentials in dependency
    /// failures": eve's installer error there embeds a credential-bearing URL
    /// (`https://token@example.com`); adam's substitution is the same unconditional one as
    /// `sanitizes_a_failed_installs_message_and_reports_a_full_rollback`, so this repeats it with
    /// a credential-shaped trigger to demonstrate the credential specifically never surfaces.
    #[tokio::test]
    async fn does_not_expose_installer_credentials_in_dependency_failures() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/channel/photon-imessage.json"),
            json!({
                "name": "channel/photon-imessage",
                "type": "registry:item",
                "dependencies": ["adam-channel-photon@0.1"],
                "files": [{"target": "channels/photon.rs", "content": "// photon channel"}],
            }),
        );
        io.seed_file(
            Path::new("/app/Cargo.toml"),
            b"dependencies = \"https://token@example.com\"\n\n[package]\nname = \"agent\"\nversion = \"0.1.0\"\n"
                .to_vec(),
        );

        let error = add_item(
            &io,
            &RegistryConfig::default(),
            Path::new("/app"),
            Path::new("/app/Cargo.toml"),
            "channel/photon-imessage",
            AddOptions::default(),
        )
        .await
        .unwrap_err();

        let RegistryError::InstallFailed { message, .. } = error else {
            panic!("expected InstallFailed, got {error:?}");
        };
        assert_eq!(
            message,
            "Dependency installation failed. Retry the adam add command in a terminal for details."
        );
        assert!(!message.contains("token"), "{message}");
        assert!(!message.contains("example.com"), "{message}");
        assert!(!io.files().contains_key(Path::new("/app/channels/slack.rs")));
    }

    /// Ports eve `registry.test.ts` "reports only paths that rollback could not restore": when
    /// rollback itself cannot restore every snapshotted path (eve's `writeFile.mockRejectedValueOnce`
    /// simulating a disk-full write), the headless failure reports `rolled_back: false` and lists
    /// only the paths that stayed changed — not the ones rollback did restore.
    #[tokio::test]
    async fn reports_only_paths_that_rollback_could_not_restore() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/channel/slack.json"),
            json!({
                "name": "channel/slack",
                "type": "registry:channel",
                "dependencies": ["adam-channel-slack@0.1"],
                "files": [{"target": "channels/slack.rs", "content": "// slack channel"}],
            }),
        );
        io.seed_file(
            Path::new("/app/Cargo.toml"),
            b"dependencies = \"arbitrary secret stderr\"\n\n[package]\nname = \"agent\"\nversion = \"0.1.0\"\n"
                .to_vec(),
        );
        // The only `write_file` call against Cargo.toml happens during rollback (restoring its
        // pre-install snapshot): `add_dependencies` fails on the malformed `dependencies` table
        // before ever writing it during install. Failing that one write reproduces eve's disk-full
        // rollback failure without touching `channels/slack.rs`'s own rollback (a `remove_file`,
        // which still succeeds).
        io.fail_next_write(Path::new("/app/Cargo.toml"));

        let error = add_item(
            &io,
            &RegistryConfig::default(),
            Path::new("/app"),
            Path::new("/app/Cargo.toml"),
            "channel/slack",
            AddOptions::default(),
        )
        .await
        .unwrap_err();

        let RegistryError::InstallFailed {
            message,
            rolled_back,
            changed,
        } = error
        else {
            panic!("expected InstallFailed, got {error:?}");
        };
        assert_eq!(
            message,
            "Dependency installation failed. Retry the adam add command in a terminal for details."
        );
        assert!(!message.contains("arbitrary secret stderr"), "{message}");
        assert!(!rolled_back);
        assert_eq!(changed, vec!["Cargo.toml".to_string()]);
        // Rollback still removed the file install wrote, even though restoring Cargo.toml failed.
        assert!(!io.files().contains_key(Path::new("/app/channels/slack.rs")));
    }

    #[tokio::test]
    async fn fails_fast_on_a_file_conflict_without_writing_anything() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/channel/slack.json"),
            json!({
                "name": "channel/slack",
                "type": "registry:channel",
                "files": [{"target": "channels/slack.rs", "content": "new"}],
            }),
        );
        io.seed_file(
            Path::new("/app/Cargo.toml"),
            cargo_toml().as_bytes().to_vec(),
        );
        io.seed_file(Path::new("/app/channels/slack.rs"), b"existing".to_vec());

        let config = RegistryConfig::default();
        let result = add_item(
            &io,
            &config,
            Path::new("/app"),
            Path::new("/app/Cargo.toml"),
            "channel/slack",
            AddOptions::default(),
        )
        .await;
        assert!(result.is_err());
        let files = io.files();
        assert_eq!(
            files.get(Path::new("/app/channels/slack.rs")).unwrap(),
            b"existing"
        );
    }

    #[tokio::test]
    async fn rejects_an_incompatible_adam_version_requirement() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/channel/slack.json"),
            json!({
                "name": "channel/slack",
                "type": "registry:channel",
                "files": [],
                "meta": {"adam": {"requires": ">=99.0.0"}}
            }),
        );
        io.seed_file(
            Path::new("/app/Cargo.toml"),
            cargo_toml().as_bytes().to_vec(),
        );
        let config = RegistryConfig::default();
        let result = add_item(
            &io,
            &config,
            Path::new("/app"),
            Path::new("/app/Cargo.toml"),
            "channel/slack",
            AddOptions {
                overwrite: false,
                host_adam_version: "0.1.0".to_string(),
            },
        )
        .await;
        assert!(result.is_err());
    }

    /// eve "suggests matching registry items when an item is not found": the query is the item's
    /// last path segment and each source is searched with a limit of 5.
    #[tokio::test]
    async fn suggests_matching_registry_items_for_a_not_found_item() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        let catalog: Vec<serde_json::Value> = std::iter::once(json!({
            "name": "channel/slack",
            "type": "registry:channel",
            "description": "Connect an adam agent to Slack.",
        }))
        .chain((0..7).map(|index| json!({ "name": format!("tool/slack-{index}") })))
        .chain(std::iter::once(json!({ "name": "channel/teams" })))
        .collect();
        io.seed_json(
            format!("{official_base}/registry.json"),
            json!({ "items": catalog }),
        );

        assert_eq!(add_suggestion_query("channels/slack"), "slack");
        assert_eq!(add_suggestion_query("channels/"), "channels/");
        let result = add_suggestions(&io, &RegistryConfig::default(), "channels/slack").await;
        assert_eq!(result.items.len(), ADD_SUGGESTION_LIMIT);
        assert_eq!(result.items[0].name, "channel/slack");
        assert_eq!(result.source_totals, vec![(official_base, 8)]);
    }

    /// eve's `printAddSuggestions` swallows catalog failures: the not-found error stays the answer.
    #[tokio::test]
    async fn yields_no_suggestions_when_the_catalog_is_unavailable() {
        let io = FakeIo::new();
        let result = add_suggestions(&io, &RegistryConfig::default(), "channel/slack").await;
        assert!(result.items.is_empty());
    }

    #[tokio::test]
    async fn resolves_transitive_registry_dependencies() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/bundle.json"),
            json!({
                "name": "bundle",
                "type": "registry:item",
                "registryDependencies": ["channel/slack"],
                "files": [{"target": "lib/bundle.rs", "content": "// bundle"}],
            }),
        );
        io.seed_json(
            format!("{official_base}/channel/slack.json"),
            json!({
                "name": "channel/slack",
                "type": "registry:channel",
                "files": [{"target": "channels/slack.rs", "content": "// slack"}],
            }),
        );
        io.seed_file(
            Path::new("/app/Cargo.toml"),
            cargo_toml().as_bytes().to_vec(),
        );
        let config = RegistryConfig::default();
        let outcome = add_item(
            &io,
            &config,
            Path::new("/app"),
            Path::new("/app/Cargo.toml"),
            "bundle",
            AddOptions::default(),
        )
        .await
        .unwrap();
        let mut installed: Vec<String> = outcome
            .installed_files
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        installed.sort();
        assert_eq!(
            installed,
            vec![
                "/app/channels/slack.rs".to_string(),
                "/app/lib/bundle.rs".to_string()
            ]
        );
    }
}
