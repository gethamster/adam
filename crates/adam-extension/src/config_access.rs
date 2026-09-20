//! `ctx.extension_config::<C>()` accessor for a mounted extension's bound configuration.
//!
//! Ground truth (see the task brief): `adam-extension` is allowed to depend on `adam-context`, and
//! this is built entirely on its existing typed-key context machinery — `ContextKey<T>`,
//! `ContextReader`/`ContextReaderExt`, `ContextContainer` — without modifying `adam-context`'s
//! source. A per-namespace, per-config-type key is constructed at runtime under a computed name
//! (`"eve.extension.config.<namespace>"`) and registered as a [`adam_context::ContextKey::transient`]
//! value (step-local, never serialized — a mounted extension's config is fixed at compile time by
//! `MountedExtension::config`, so there is nothing durable to serialize here; it only needs to be
//! *readable* through the ambient context during a step).
//!
//! `ContextKey::transient` is a `const fn` that requires a `'static str` name, so a name computed
//! at runtime is interned once per namespace behind a small leaked-string cache (`key_name`) —
//! bounded by the number of distinct namespaces a process mounts, which is small and fixed for the
//! process's lifetime, so the leak is a one-time, effectively-static cost, not a per-call one.
//!
//! `adam-runtime`/`adam-session` (which don't fully exist yet — see the ground truth) own actually
//! *populating* this key from `MountedExtension::config` into the active `ContextContainer` once a
//! session boundary exists to do it at. This module provides the accessor and the write-side
//! primitive ([`set_extension_config`]) either side can call; wiring the populate call into the
//! session/tool-dispatch path is:
//!
//! TODO(adam-runtime): call `config_access::set_extension_config` with each mounted extension's
//! `MountedExtension::config` when building a step's `ContextContainer`, once the session tier
//! exists.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_context::{ContextContainer, ContextKey, ContextReader, ContextReaderExt};
use parking_lot::Mutex;

static KEY_NAME_CACHE: LazyLock<Mutex<HashMap<String, &'static str>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Interns `"eve.extension.config.<namespace>"` as a `'static str`, reusing a prior interning for
/// the same namespace.
fn key_name(namespace: &str) -> &'static str {
    let mut cache = KEY_NAME_CACHE.lock();
    if let Some(existing) = cache.get(namespace) {
        return existing;
    }
    let leaked: &'static str =
        Box::leak(format!("eve.extension.config.{namespace}").into_boxed_str());
    cache.insert(namespace.to_string(), leaked);
    leaked
}

fn extension_config_key<C: Send + Sync + 'static>(namespace: &str) -> ContextKey<Arc<C>> {
    ContextKey::transient(key_name(namespace))
}

/// Stores a mounted extension's typed configuration into a context container, keyed by its mount
/// namespace. Step-local: never serialized, must be set again on every step.
pub fn set_extension_config<C: Send + Sync + 'static>(
    container: &mut ContextContainer,
    namespace: &str,
    value: Arc<C>,
) {
    container.set_virtual_context(&extension_config_key::<C>(namespace), value);
}

/// Reads a mounted extension's typed configuration by namespace (`ctx.extension_config::<C>()`).
pub trait ExtensionConfigAccess: ContextReader {
    fn extension_config<C: Send + Sync + 'static>(&self, namespace: &str) -> Option<Arc<C>> {
        self.get(&extension_config_key::<C>(namespace)).cloned()
    }
}

impl<R: ContextReader + ?Sized> ExtensionConfigAccess for R {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interns_the_same_name_for_the_same_namespace() {
        let first = key_name("acme-crm");
        let second = key_name("acme-crm");
        assert_eq!(first, second);
        assert!(std::ptr::eq(first, second));
        assert_eq!(first, "eve.extension.config.acme-crm");
        assert_ne!(key_name("other"), first);
    }

    #[derive(Debug, PartialEq)]
    struct CrmConfig {
        api_key: String,
    }

    #[test]
    fn round_trips_a_mounted_extensions_config_through_a_context_container() {
        let mut container = ContextContainer::default();
        set_extension_config(
            &mut container,
            "acme-crm",
            Arc::new(CrmConfig {
                api_key: "secret".to_string(),
            }),
        );
        let config = container.extension_config::<CrmConfig>("acme-crm").unwrap();
        assert_eq!(config.api_key, "secret");
        assert!(
            container
                .extension_config::<CrmConfig>("other-namespace")
                .is_none()
        );
    }
}
