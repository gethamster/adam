//! `list` is `search` with no query (`registry.ts`'s `runRegistryListCommand`, which calls the
//! same `browseRegistryItems` path as search with `query: undefined`).

use crate::config::RegistryConfig;
use crate::error::RegistryError;
use crate::io::Io;
use crate::search::{RegistryCatalogResult, search};

/// Lists registry items from every configured source, or one selected source.
pub async fn list(
    io: &dyn Io,
    config: &RegistryConfig,
    source: Option<&str>,
) -> Result<RegistryCatalogResult, RegistryError> {
    search(io, config, None, source, None).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FakeIo;
    use serde_json::json;

    #[tokio::test]
    async fn lists_the_official_registry_by_default() {
        let io = FakeIo::new();
        let official_base = crate::address::resolve_official_registry_url(None).unwrap();
        io.seed_json(
            format!("{official_base}/registry.json"),
            json!({"items": [{"name": "channel/slack"}]}),
        );
        let config = RegistryConfig::default();
        let result = list(&io, &config, None).await.unwrap();
        assert_eq!(result.items.len(), 1);
    }
}
