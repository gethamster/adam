//! Authored named state slots (`public/definitions/state.ts`, exported from `eve/context`).

use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::container::load_context;
use crate::error::{ContextError, ContextResult};
use crate::key::ContextKey;

const RESERVED_STATE_NAME_PREFIX: &str = "eve.";
/// Prefix reserved for versioned, framework-generated mounted state keys.
pub const MOUNTED_STATE_PREFIX: &str = "eve:mount.";

/// Stable identity shared by mount loading and legacy state adoption.
pub fn state_mount_id(node_id: &str, logical_path: &str) -> String {
    format!("{}:{node_id}:{logical_path}", node_id.len())
}

/// Creates an unambiguous mounted key using the wire format's encodeURIComponent alphabet.
pub fn mounted_state_key_name(mount_id: &str, name: &str) -> String {
    fn encode(value: &str) -> String {
        use std::fmt::Write;
        let mut encoded = String::new();
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
                encoded.push(char::from(byte));
            } else {
                write!(&mut encoded, "%{byte:02X}").expect("writing to String succeeds");
            }
        }
        encoded
    }
    format!(
        "{MOUNTED_STATE_PREFIX}v1:{}:{}",
        encode(mount_id),
        encode(name)
    )
}

/// Typed handle returned by [`define_state`]: reads and updates a named durable context slot.
///
/// Every operation requires an active eve context and fails outside one.
pub struct StateHandle<T: 'static> {
    key: ContextKey<T>,
    initial: Arc<dyn Fn() -> T + Send + Sync>,
}

impl<T: Clone + Send + Sync + 'static> StateHandle<T> {
    /// The current value; `initial()` on first access within a context.
    pub fn get(&self) -> ContextResult<T> {
        let ctx = load_context()?;
        let mut container = ctx.lock();
        Ok(container.ensure(&self.key, || (self.initial)()).clone())
    }

    /// Replaces the value with `f(current)`.
    pub fn update(&self, f: impl FnOnce(T) -> T) -> ContextResult<()> {
        let ctx = load_context()?;
        let mut container = ctx.lock();
        let current = container.ensure(&self.key, || (self.initial)()).clone();
        container.set(&self.key, f(current));
        Ok(())
    }
}

/// `defineState`: a typed, named state slot backed by a durable context key. `initial` produces
/// the value on first access within a context; values survive workflow step boundaries.
///
/// Names under the reserved `eve.` prefix are rejected: colliding with a framework key would
/// silently corrupt context serialization.
pub fn define_state<T>(
    name: &str,
    initial: impl Fn() -> T + Send + Sync + 'static,
) -> ContextResult<StateHandle<T>>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    if name.starts_with(MOUNTED_STATE_PREFIX) {
        return Err(ContextError::new(
            "defineState() uses a reserved mounted-state prefix.",
        ));
    }
    if let Some(rest) = name.strip_prefix(RESERVED_STATE_NAME_PREFIX) {
        return Err(ContextError::new(format!(
            "defineState() name \"{name}\" uses the reserved \"{RESERVED_STATE_NAME_PREFIX}\" prefix, which eve reserves for its own framework context keys (e.g. \"eve.channel\", \"eve.bundle\"). Colliding with one silently corrupts context serialization. Use your own namespace, e.g. \"my-agent.{rest}\"."
        )));
    }
    let scope = adam_definitions::extension_scope::ExtensionConfigScope::current();
    let key_name = scope
        .as_ref()
        .and_then(|scope| scope.state_mount_id())
        .map(|mount_id| mounted_state_key_name(mount_id, name))
        .unwrap_or_else(|| name.to_string());
    Ok(StateHandle {
        key: ContextKey::dynamic(key_name)?,
        initial: Arc::new(initial),
    })
}

/// 1:1 port of eve's `public/definitions/state.test.ts` ("defineState").
#[cfg(test)]
mod eve_tests {
    use serde::Deserialize;

    use super::*;
    use crate::container::{ContextContainer, share, with_context};

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Count {
        count: u32,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Label {
        value: String,
    }

    fn run_in_context<R>(f: impl FnOnce() -> R) -> R {
        with_context(&share(ContextContainer::new()), f)
    }

    #[test]
    fn two_mount_factories_isolate_state_and_restore_without_alias_or_path_collisions() {
        use adam_definitions::extension::BoundExtensionConfig;
        use adam_definitions::extension_scope::ExtensionConfigScope;
        let mount = |id: &str| {
            ExtensionConfigScope::default().with_state_mount(
                id.into(),
                "same-alias".into(),
                "same-package".into(),
                BoundExtensionConfig {
                    package_name: "same-package".into(),
                    config_json: serde_json::json!({}),
                    config: Arc::new(()),
                },
            )
        };
        let a = mount("root:extensions/a.rs")
            .run(|| define_state("count", || 0u32))
            .unwrap();
        let b = mount("child:extensions/a.rs")
            .run(|| define_state("count", || 100u32))
            .unwrap();
        let ctx = share(ContextContainer::new());
        with_context(&ctx, || {
            a.update(|value| value + 1).unwrap();
            b.update(|value| value + 2).unwrap();
        });
        let raw = crate::serialize_context(&ctx.lock()).unwrap();
        assert_eq!(raw["eve.stateLayout"], 1);
        assert_eq!(
            raw[&mounted_state_key_name("root:extensions/a.rs", "count")],
            1
        );
        assert_eq!(
            raw[&mounted_state_key_name("child:extensions/a.rs", "count")],
            102
        );
        let restored = share(futures::executor::block_on(crate::deserialize_context(raw)).unwrap());
        with_context(&restored, || {
            assert_eq!(a.get().unwrap(), 1);
            assert_eq!(b.get().unwrap(), 102);
        });
        assert_ne!(
            mounted_state_key_name("a:b", "c"),
            mounted_state_key_name("a", "b:c")
        );
        assert_ne!(state_mount_id("a:b", "c"), state_mount_id("a", "b:c"));
        assert_eq!(
            mounted_state_key_name("/å", "x y"),
            "eve:mount.v1:%2F%C3%A5:x%20y"
        );
        assert!(define_state("eve:mount.v1:forged:count", || 0u32).is_err());
    }

    #[test]
    fn get_throws_outside_als() {
        let counter = define_state("test.get.throws", || Count { count: 0 }).unwrap();
        let error = counter.get().unwrap_err();
        assert!(
            error.message().contains("No active eve context"),
            "{error:?}"
        );
    }

    #[test]
    fn rejects_names_using_the_reserved_eve_prefix() {
        for name in ["eve.channel", "eve.budget"] {
            let error = define_state(name, || Count { count: 0 })
                .err()
                .expect("reserved name is rejected");
            assert!(error.message().contains("reserved"), "{error:?}");
        }
    }

    #[test]
    fn get_returns_initial_on_first_read_inside_als() {
        let counter = define_state("test.get.initial", || Count { count: 0 }).unwrap();
        run_in_context(|| assert_eq!(counter.get().unwrap(), Count { count: 0 }));
    }

    #[test]
    fn update_applies_a_function_to_the_current_value() {
        let counter = define_state("test.update.apply", || Count { count: 0 }).unwrap();
        run_in_context(|| {
            counter.update(|s| Count { count: s.count + 1 }).unwrap();
            counter.update(|s| Count { count: s.count + 1 }).unwrap();
            assert_eq!(counter.get().unwrap(), Count { count: 2 });
        });
    }

    #[test]
    fn update_throws_outside_als() {
        let counter = define_state("test.update.throws", || Count { count: 0 }).unwrap();
        let error = counter
            .update(|s| Count { count: s.count + 1 })
            .unwrap_err();
        assert!(
            error.message().contains("No active eve context"),
            "{error:?}"
        );
    }

    #[test]
    fn separate_handles_with_different_names_are_independent() {
        let a = define_state("test.independent.a2", || Label { value: "a".into() }).unwrap();
        let b = define_state("test.independent.b2", || Label { value: "b".into() }).unwrap();
        run_in_context(|| {
            a.update(|_| Label { value: "aa".into() }).unwrap();
            assert_eq!(a.get().unwrap(), Label { value: "aa".into() });
            assert_eq!(b.get().unwrap(), Label { value: "b".into() });
        });
    }
}
