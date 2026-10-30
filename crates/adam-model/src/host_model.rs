//! Exclusive host-owned resolution of native model descriptors.
//!
//! A host that owns its models (for example a VM-attached Vertex identity) installs one
//! factory before serving. The default resolver then hands it every complete descriptor and
//! refuses bare ids, so no environment key or gateway can stand in for the host's model.
use std::sync::Arc;

use adam_definitions::agent::ModelInstance;
use parking_lot::RwLock;

use crate::error::{ModelError, ModelResult};
use crate::model::SharedModel;

/// Exclusive host-owned resolution of a complete native model descriptor.
/// The host validates the model, API and endpoint together before supplying credentials.
pub type HostModelFactory = Arc<dyn Fn(&ModelInstance) -> ModelResult<SharedModel> + Send + Sync>;
static HOST_MODEL_FACTORY: RwLock<Option<HostModelFactory>> = RwLock::new(None);

/// Bind native model ownership before serving. While bound, bare ids and gateways are denied.
/// `None` preserves the ordinary SDK resolver and existing credential factories.
pub fn install_host_model_factory(factory: Option<HostModelFactory>) {
    *HOST_MODEL_FACTORY.write() = factory;
}

/// The installed factory, if a host owns model resolution.
pub(crate) fn installed() -> Option<HostModelFactory> {
    HOST_MODEL_FACTORY.read().clone()
}

/// Refuses a bare model id while a host owns model resolution.
pub(crate) fn deny_bare_id() -> ModelResult<()> {
    if HOST_MODEL_FACTORY.read().is_some() {
        return Err(ModelError::config(
            "Host-owned native models require an explicit descriptor.",
        ));
    }
    Ok(())
}
