//! Reads explicit step-local configuration overrides or the current mounted source's config.
//!
//! Mount configuration is never looked up in a process-global package map. An override is a
//! transient typed context value; otherwise the accessor uses only the executing source's
//! immutable ancestry, including its nearest enclosing package mount.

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
    fn reads_only_the_runtime_scope_or_an_explicit_transient_override() {
        let scope = adam_definitions::extension_scope::ExtensionConfigScope::default().with_mount(
            "acme-bound".into(),
            "acme-bound".into(),
            adam_definitions::extension::BoundExtensionConfig {
                package_name: "@acme/bound".into(),
                config_json: serde_json::json!({"api_key":"bound"}),
                config: Arc::new(CrmConfig {
                    api_key: "bound".into(),
                }),
            },
        );
        let container = ContextContainer::default();
        assert!(
            container
                .extension_config::<CrmConfig>("acme-bound")
                .is_none()
        );
        scope.run(|| {
            assert_eq!(
                container
                    .extension_config::<CrmConfig>("acme-bound")
                    .unwrap()
                    .api_key,
                "bound"
            );
            assert!(container.extension_config::<String>("acme-bound").is_none());
        });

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
