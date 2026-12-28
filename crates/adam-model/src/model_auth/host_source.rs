//! Additive host-owned credential seam. Hosts install this before serving requests.
//! An installed source precedes static keys and development gateways.
use super::transport::ModelCredentialSource;
use parking_lot::RwLock;
use std::sync::Arc;

/// Return a source only for a provider the host owns. With a factory installed,
/// an unassigned provider is denied instead of falling back.
pub type HostCredentialFactory =
    Arc<dyn Fn(&str) -> Option<Arc<dyn ModelCredentialSource>> + Send + Sync>;
static FACTORY: RwLock<Option<HostCredentialFactory>> = RwLock::new(None);

/// Install explicit host credential ownership. `None` preserves ordinary SDK behavior.
pub fn install_host_credential_factory(factory: Option<HostCredentialFactory>) {
    *FACTORY.write() = factory;
}
pub(crate) fn source(provider: &str) -> crate::ModelResult<Option<Arc<dyn ModelCredentialSource>>> {
    let factory = FACTORY.read().clone();
    match factory {
        None => Ok(None),
        Some(factory) => factory(provider).map(Some).ok_or_else(|| {
            crate::ModelError::config(
                "The host has no assigned credential for this model provider.",
            )
        }),
    }
}

/// The current value of a key variable, or `None` when the host has none.
pub type HostKeyLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;
static KEY_LOOKUP: RwLock<Option<HostKeyLookup>> = RwLock::new(None);

/// Install a lookup for keys the host receives while the process runs. Only a model instance
/// that names its key variable (`api_key_env`) uses it, and only when the environment the
/// resolver was built with lacks that variable. Without a lookup, or without an answer, such an
/// instance is refused as before.
pub fn install_host_key_lookup(lookup: Option<HostKeyLookup>) {
    *KEY_LOOKUP.write() = lookup;
}
pub(crate) fn key(env: &str) -> Option<String> {
    let lookup = KEY_LOOKUP.read().clone()?;
    lookup(env).filter(|key| !key.trim().is_empty())
}
