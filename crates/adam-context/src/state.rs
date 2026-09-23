//! Authored named state slots (`public/definitions/state.ts`, exported from `eve/context`).

use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::container::load_context;
use crate::error::{ContextError, ContextResult};
use crate::key::ContextKey;

const RESERVED_STATE_NAME_PREFIX: &str = "eve.";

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
    if let Some(rest) = name.strip_prefix(RESERVED_STATE_NAME_PREFIX) {
        return Err(ContextError::new(format!(
            "defineState() name \"{name}\" uses the reserved \"{RESERVED_STATE_NAME_PREFIX}\" prefix, which eve reserves for its own framework context keys (e.g. \"eve.channel\", \"eve.bundle\"). Colliding with one silently corrupts context serialization. Use your own namespace, e.g. \"my-agent.{rest}\"."
        )));
    }
    Ok(StateHandle {
        key: ContextKey::dynamic(name)?,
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
