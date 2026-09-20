//! Port of `cli/commands/registry.ts`'s `getRegistryItemManifest`/`runRegistryViewCommand`.

use crate::address::{item_address, resolve_fetch_url, resolve_official_registry_url};
use crate::config::RegistryConfig;
use crate::error::RegistryError;
use crate::io::Io;
use crate::item::RegistryItem;

/// Resolves one official, configured, or URL-addressed item manifest.
pub async fn show(
    io: &dyn Io,
    config: &RegistryConfig,
    item: &str,
) -> Result<RegistryItem, RegistryError> {
    let config = &crate::config::with_built_in_registries(config.clone());
    let official_base = resolve_official_registry_url(None)?;
    let address = item_address(item, &official_base);
    let url = resolve_fetch_url(&address, config)?;
    let document = io.fetch_json(&url).await.map_err(|error| match error {
        crate::error::IoError::Http { status: 404, .. } => RegistryError::NotFound {
            item: item.to_string(),
        },
        other => RegistryError::message(other.to_string()),
    })?;
    serde_json::from_value(document).map_err(RegistryError::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FakeIo;
    use serde_json::json;

    #[tokio::test]
    async fn resolves_an_official_item() {
        let io = FakeIo::new();
        let official_base = resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/channel/slack.json"),
            json!({"name": "channel/slack", "type": "registry:channel", "files": []}),
        );
        let config = RegistryConfig::default();
        let item = show(&io, &config, "channel/slack").await.unwrap();
        assert_eq!(item.name, "channel/slack");
    }

    #[tokio::test]
    async fn resolves_a_namespaced_item() {
        let io = FakeIo::new();
        io.seed_json(
            "https://example.com/r/crm.json",
            json!({"name": "crm", "type": "registry:tool", "files": []}),
        );
        let mut config = RegistryConfig::default();
        config.registries.insert(
            "@acme".to_string(),
            crate::config::RegistrySource::Url("https://example.com/r/{name}.json".to_string()),
        );
        let item = show(&io, &config, "@acme/crm").await.unwrap();
        assert_eq!(item.name, "crm");
    }
}
