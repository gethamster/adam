//! Address resolution (`cli/commands/registry.ts`'s `resolveOfficialRegistryUrl`/`itemAddress`).

use thiserror::Error;
use url::Url;

/// adam's analog of eve's `@skills` built-in registry namespace.
pub const SKILLS_REGISTRY: &str = "@skills";
/// URL template for the skills.sh registry (kept verbatim from eve save for the `agent` query
/// param, which now identifies adam instead of eve).
pub const SKILLS_REGISTRY_URL_TEMPLATE: &str = "https://www.skills.sh/r/{name}?agent=adam";

/// The official registry's default base: the registry embedded in this binary
/// ([`crate::embedded`]).
const DEFAULT_OFFICIAL_REGISTRY_URL: &str = crate::embedded::EMBEDDED_REGISTRY_BASE;
/// Env var override, adam's analog of `EVE_DEV_OFFICIAL_REGISTRY_URL`: an HTTP(S) registry URL, or
/// a local registry directory (an absolute or `./`-relative path, or a `file://` URL) in the
/// embedded registry's source layout.
pub const ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV: &str = "ADAM_DEV_OFFICIAL_REGISTRY_URL";

/// Errors resolving the official registry URL.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum AddressError {
    #[error("{0} must be an HTTP(S) URL or a local registry directory.")]
    NotHttp(&'static str),
    #[error("{0} must not include credentials.")]
    HasCredentials(&'static str),
    #[error("{0} must not include a query or fragment.")]
    HasQueryOrFragment(&'static str),
}

/// Resolves the official registry URL, honoring an explicit development trust override.
///
/// The override makes its registry eligible to supply setup commands, so callers should read it
/// from the process environment (`ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV`) rather than project
/// configuration, mirroring eve's `resolveOfficialRegistryUrl`.
///
/// With no override this is the embedded registry. A local directory resolves to a `file://` base
/// whose items [`crate::embedded::serve`] reads from disk.
pub fn resolve_official_registry_url(configured: Option<&str>) -> Result<String, AddressError> {
    const FIELD: &str = "ADAM_DEV_OFFICIAL_REGISTRY_URL";
    let Some(configured) = configured.filter(|value| !value.trim().is_empty()) else {
        return Ok(DEFAULT_OFFICIAL_REGISTRY_URL.to_string());
    };
    let local = configured
        .strip_prefix(crate::embedded::LOCAL_REGISTRY_SCHEME)
        .or_else(|| {
            (configured.starts_with('/')
                || configured.starts_with("./")
                || configured.starts_with("../"))
            .then_some(configured)
        });
    if let Some(path) = local {
        let absolute = std::path::absolute(path).map_err(|_| AddressError::NotHttp(FIELD))?;
        let display = absolute.display().to_string();
        return Ok(format!(
            "{}{}",
            crate::embedded::LOCAL_REGISTRY_SCHEME,
            display.trim_end_matches('/')
        ));
    }
    let mut url = Url::parse(configured).map_err(|_| AddressError::NotHttp(FIELD))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(AddressError::NotHttp(FIELD));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(AddressError::HasCredentials(FIELD));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(AddressError::HasQueryOrFragment(FIELD));
    }
    let trimmed_path = url.path().trim_end_matches('/').to_string();
    url.set_path(&trimmed_path);
    Ok(url.as_str().trim_end_matches('/').to_string())
}

/// The official registry base this process uses: [`ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV`] when set,
/// otherwise the embedded registry.
// The CLI-facing process environment is exactly the trust boundary this override needs (eve reads
// `EVE_DEV_OFFICIAL_REGISTRY_URL` from `process.env` the same way); this is not a workflow body.
#[allow(clippy::disallowed_methods)]
pub fn official_registry_base() -> Result<String, AddressError> {
    resolve_official_registry_url(
        std::env::var(ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV)
            .ok()
            .as_deref(),
    )
}

/// Resolves an item argument to its fully qualified address: `@ns/...` and `http(s)://...` pass
/// through unchanged; anything else is resolved against the official registry base
/// (`{base}/{item}.json`).
pub fn item_address(item: &str, official_registry_base: &str) -> String {
    if item.starts_with('@') || item.starts_with("http://") || item.starts_with("https://") {
        item.to_string()
    } else {
        format!("{official_registry_base}/{item}.json")
    }
}

/// Resolves a fully qualified address (as produced by [`item_address`]) to a fetchable URL: a raw
/// `http(s)://` address passes through; a `@namespace/name` address is resolved against the
/// configured registry's item-fetch template (`{name}` substituted for the address's remainder
/// past the namespace).
pub fn resolve_fetch_url(
    address: &str,
    config: &crate::config::RegistryConfig,
) -> Result<String, crate::error::RegistryError> {
    if address.starts_with("http://")
        || address.starts_with("https://")
        || address.starts_with(crate::embedded::EMBEDDED_REGISTRY_BASE)
        || address.starts_with(crate::embedded::LOCAL_REGISTRY_SCHEME)
    {
        return Ok(address.to_string());
    }
    let Some(rest) = address.strip_prefix('@') else {
        return Err(crate::error::RegistryError::message(format!(
            "Registry item addresses must be a namespace or URL: {address}"
        )));
    };
    let (namespace_tail, name) = rest.split_once('/').unwrap_or((rest, ""));
    let namespace = format!("@{namespace_tail}");
    let template = config
        .registries
        .get(&namespace)
        .ok_or_else(|| {
            crate::error::RegistryError::message(format!(
                "No registry is configured for namespace {namespace}."
            ))
        })?
        .url();
    Ok(template.replace("{name}", name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_the_embedded_registry() {
        assert_eq!(
            resolve_official_registry_url(None).unwrap(),
            "adam://registry"
        );
        assert_eq!(
            resolve_official_registry_url(Some("")).unwrap(),
            "adam://registry"
        );
    }

    #[test]
    fn a_local_directory_resolves_to_a_file_base() {
        assert_eq!(
            resolve_official_registry_url(Some("/srv/registry/")).unwrap(),
            "file:///srv/registry"
        );
        assert_eq!(
            resolve_official_registry_url(Some("file:///srv/registry")).unwrap(),
            "file:///srv/registry"
        );
    }

    #[test]
    fn embedded_and_local_addresses_fetch_as_is() {
        let config = crate::config::RegistryConfig::default();
        assert_eq!(
            resolve_fetch_url("adam://registry/channel/slack.json", &config).unwrap(),
            "adam://registry/channel/slack.json"
        );
        assert_eq!(
            resolve_fetch_url("file:///srv/registry/memory/file.json", &config).unwrap(),
            "file:///srv/registry/memory/file.json"
        );
    }

    #[test]
    fn trims_trailing_slashes() {
        assert_eq!(
            resolve_official_registry_url(Some("https://example.com/r/")).unwrap(),
            "https://example.com/r"
        );
    }

    #[test]
    fn rejects_non_http_credentials_and_query() {
        assert_eq!(
            resolve_official_registry_url(Some("ftp://example.com")),
            Err(AddressError::NotHttp("ADAM_DEV_OFFICIAL_REGISTRY_URL"))
        );
        assert_eq!(
            resolve_official_registry_url(Some("https://user:pass@example.com")),
            Err(AddressError::HasCredentials(
                "ADAM_DEV_OFFICIAL_REGISTRY_URL"
            ))
        );
        assert_eq!(
            resolve_official_registry_url(Some("https://example.com?x=1")),
            Err(AddressError::HasQueryOrFragment(
                "ADAM_DEV_OFFICIAL_REGISTRY_URL"
            ))
        );
    }

    #[test]
    fn resolves_item_addresses() {
        assert_eq!(
            item_address("channel/slack", "https://registry.example.com/r"),
            "https://registry.example.com/r/channel/slack.json"
        );
        assert_eq!(
            item_address("@acme/crm", "https://registry.example.com/r"),
            "@acme/crm"
        );
        assert_eq!(
            item_address(
                "https://example.com/x.json",
                "https://registry.example.com/r"
            ),
            "https://example.com/x.json"
        );
    }

    #[test]
    fn resolves_namespaced_addresses_against_configured_sources() {
        let mut config = crate::config::RegistryConfig::default();
        config.registries.insert(
            "@acme".to_string(),
            crate::config::RegistrySource::Url("https://example.com/r/{name}.json".to_string()),
        );
        assert_eq!(
            resolve_fetch_url("@acme/crm", &config).unwrap(),
            "https://example.com/r/crm.json"
        );
        assert_eq!(
            resolve_fetch_url("https://x.example.com/y.json", &config).unwrap(),
            "https://x.example.com/y.json"
        );
        assert!(resolve_fetch_url("@unknown/x", &config).is_err());
    }
}
