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
