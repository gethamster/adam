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
