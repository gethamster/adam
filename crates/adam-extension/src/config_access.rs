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
//! The context value is an override: when no step has set one, the accessor falls back to the
//! process-global registry the runtime binds every mount into while hydrating a compiled agent
//! (`adam_runtime::bind_extension_mount_configs`, eve's mount-module evaluation binding into
//! `public/definitions/extension.ts`'s `configRegistry`), keyed by the extension's package
//! namespace (`CompiledExtensionMount::package_namespace`, e.g. `acme-crm` for `@acme/crm`).
//! Extension code with its own `PACKAGE` static in scope reads the same registry through
//! `adam_definitions::ExtensionPackage::config`.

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

/// Stores a step-local override of a mounted extension's typed configuration into a context
/// container, keyed by its package namespace. Never serialized; must be set again on every step.
pub fn set_extension_config<C: Send + Sync + 'static>(
    container: &mut ContextContainer,
    namespace: &str,
    value: Arc<C>,
) {
    container.set_virtual_context(&extension_config_key::<C>(namespace), value);
}

/// Reads a mounted extension's typed configuration by package namespace
/// (`ctx.extension_config::<C>()`): the step-local override when one is set, else the config the
/// runtime bound for the mount.
pub trait ExtensionConfigAccess: ContextReader {
    fn extension_config<C: Send + Sync + 'static>(&self, namespace: &str) -> Option<Arc<C>> {
        if let Some(value) = self.get(&extension_config_key::<C>(namespace)) {
            return Some(Arc::clone(value));
        }
        let bound = adam_definitions::extension::bound_extension_config(namespace)?;
        bound.config.downcast::<C>().ok()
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

    #[test]
    fn falls_back_to_the_config_the_runtime_bound_for_the_mount() {
        adam_definitions::extension::bind_extension_config(
            "acme-bound",
            "@acme/bound",
            serde_json::json!({"api_key": "bound"}),
            Arc::new(CrmConfig {
                api_key: "bound".to_string(),
            }),
        );
        let container = ContextContainer::default();
        let config = container
            .extension_config::<CrmConfig>("acme-bound")
            .unwrap();
        assert_eq!(config.api_key, "bound");
        assert!(container.extension_config::<String>("acme-bound").is_none());

        let mut overridden = ContextContainer::default();
        set_extension_config(
            &mut overridden,
            "acme-bound",
            Arc::new(CrmConfig {
                api_key: "override".to_string(),
            }),
        );
        assert_eq!(
            overridden
                .extension_config::<CrmConfig>("acme-bound")
                .unwrap()
                .api_key,
            "override"
        );
    }
}
