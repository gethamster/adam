//! The official registry resolves from the copy embedded in the binary, with no network: `RealIo`
//! is pointed at nothing but the embedded registry, and an HTTP client that cannot connect
//! anywhere proves no request leaves the process.

use std::time::Duration;

use adam_registry::{AddOptions, RealIo, RegistryConfig, add_item, list, show};

/// A `RealIo` whose HTTP client routes every request through an unroutable proxy, so any network
/// fetch fails fast instead of silently succeeding.
fn offline_io() -> RealIo {
    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::all("http://127.0.0.1:9").expect("proxy"))
        .timeout(Duration::from_secs(2))
        .build()
        .expect("client");
    RealIo::with_client(client)
}

#[tokio::test]
async fn lists_the_embedded_catalog_offline() {
    let result = list(&offline_io(), &RegistryConfig::default(), None)
        .await
        .expect("list");
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    let names: Vec<&str> = result.items.iter().map(|item| item.name.as_str()).collect();
    assert!(names.contains(&"channel/slack"), "{names:?}");
    assert!(names.contains(&"memory/file"), "{names:?}");
    // Hidden items are filtered, exactly as for a hosted official registry.
    assert!(
        !names.contains(&"experimental/self-modification"),
        "{names:?}"
    );
}

#[tokio::test]
async fn shows_an_embedded_item_offline() {
    let item = show(&offline_io(), &RegistryConfig::default(), "channel/slack")
        .await
        .expect("show");
    assert_eq!(item.name, "channel/slack");
}

#[tokio::test]
async fn installs_an_embedded_item_offline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cargo_toml = dir.path().join("Cargo.toml");
    std::fs::write(
        &cargo_toml,
        "[package]\nname = \"agent\"\nversion = \"0.0.0\"\n\n[dependencies]\n",
    )
    .expect("manifest");
    let outcome = add_item(
        &offline_io(),
        &RegistryConfig::default(),
        dir.path(),
        &cargo_toml,
        "memory/file",
        AddOptions {
            overwrite: false,
            host_adam_version: env!("CARGO_PKG_VERSION").to_string(),
        },
    )
    .await
    .expect("add");
    let written = std::fs::read_to_string(dir.path().join("agent/memory/file.rs")).expect("file");
    assert!(written.contains("adam::memory::file::file_memory"));
    assert_eq!(outcome.installed_files.len(), 1);
    assert_eq!(outcome.declared_setups.len(), 1);
    assert_eq!(
        outcome.declared_setups[0].args,
        ["integration", "setup", "file-memory"]
    );
}

/// Every item in the embedded index parses as a manifest, its `meta.adam` parses, its files are
/// embedded Rust sources installed under `agent/`, and every crate it depends on is an adam crate.
#[test]
fn every_embedded_item_parses_and_its_files_exist() {
    use adam_registry::embedded::{REGISTRY_INDEX_FILE, embedded_file};
    use adam_registry::metadata::adam_metadata_from_registry_item;

    let index: serde_json::Value =
        serde_json::from_str(embedded_file(REGISTRY_INDEX_FILE).expect("embedded index"))
            .expect("index parses");
    let items = index["items"].as_array().expect("items array");
    assert!(items.len() >= 70, "only {} embedded items", items.len());

    let mut names = std::collections::BTreeSet::new();
    for raw in items {
        let item: adam_registry::RegistryItem =
            serde_json::from_value(raw.clone()).expect("item manifest parses");
        assert!(
            names.insert(item.name.clone()),
            "duplicate item {}",
            item.name
        );
        assert!(item.title.is_some(), "{} has no title", item.name);
        assert!(
            item.description.is_some(),
            "{} has no description",
            item.name
        );

        let metadata = adam_metadata_from_registry_item(&item)
            .unwrap_or_else(|| panic!("{} has no parseable meta.adam", item.name));
        let requires = metadata.requires.as_deref().expect("meta.adam.requires");
        semver::VersionReq::parse(requires).expect("requires is a semver range");
        for setup in metadata.setup.iter().flatten() {
            assert_eq!(
                (setup.package.as_str(), setup.bin.as_str()),
                ("adam", "adam"),
                "{}: setups run through the installed adam binary",
                item.name
            );
        }

        for dependency in &item.dependencies {
            assert!(
                dependency.starts_with("adam-"),
                "{} depends on non-adam crate {dependency}",
                item.name
            );
        }

        for file in &item.files {
            let path = file.path.as_deref().expect("files[].path");
            let content = embedded_file(path)
                .unwrap_or_else(|| panic!("{}: {path} is not embedded", item.name));
            assert!(!content.trim().is_empty(), "{path} is empty");
            assert!(path.ends_with(".rs"), "{path} is not a Rust source");
            assert!(
                file.target.starts_with("agent/") && file.target.ends_with(".rs"),
                "{}: target {}",
                item.name,
                file.target
            );
            assert!(
                !content.contains("export default") && !content.contains("import {"),
                "{path} still contains TypeScript"
            );
        }
        for name in item.env_vars.keys() {
            assert!(
                name.chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'),
                "{}: env var {name}",
                item.name
            );
        }
    }
}

/// Serving an item inlines its source and carries its environment variables through.
#[tokio::test]
async fn serves_an_embedded_connection_with_its_source_inline() {
    let item = show(
        &offline_io(),
        &RegistryConfig::default(),
        "connection/browser-use",
    )
    .await
    .expect("show");
    let content = item.files[0].content.as_deref().expect("inlined content");
    assert!(content.contains("adam::connection!"), "{content}");
    assert_eq!(item.files[0].target, "agent/connections/browser-use.rs");
    assert!(item.env_vars.contains_key("BROWSER_USE_API_KEY"));
}
