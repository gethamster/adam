//! Ambient accessors for authored code (`context/accessors.ts`). Every function errors when called
//! outside a managed step execution.

use crate::container::load_context;
use crate::error::{ContextError, ContextResult};
use crate::key::{ContextKey, ContextReaderExt};

/// Returns the current value of a context key, or `None` when unset.
pub fn get_context<T: Clone + Send + Sync + 'static>(
    key: &ContextKey<T>,
) -> ContextResult<Option<T>> {
    Ok(load_context()?.lock().get(key).cloned())
}

/// Returns the current value of a context key, erroring when unset.
pub fn require_context<T: Clone + Send + Sync + 'static>(key: &ContextKey<T>) -> ContextResult<T> {
    let ctx = load_context()?;
    let guard = ctx.lock();
    guard
        .get(key)
        .cloned()
        .ok_or_else(|| ContextError::new(format!("Context key \"{}\" is not set.", key.name())))
}

/// Returns whether the key is currently set in the active context.
pub fn has_context<T: Send + Sync + 'static>(key: &ContextKey<T>) -> ContextResult<bool> {
    Ok(load_context()?.lock().has(key))
}

/// Sets the durable value of a context key in the active context. The new durable value is
/// serialized at the end of the step and survives future workflow steps and turns.
pub fn set_context<T: Clone + Send + Sync + 'static>(
    key: &ContextKey<T>,
    value: T,
) -> ContextResult<T> {
    let ctx = load_context()?;
    let mut guard = ctx.lock();
    Ok(guard.set(key, value).clone())
}

/// Sets the durable value from an updater that receives the current value (or `None`).
pub fn update_context<T: Clone + Send + Sync + 'static>(
    key: &ContextKey<T>,
    updater: impl FnOnce(Option<&T>) -> T,
) -> ContextResult<T> {
    let ctx = load_context()?;
    let mut guard = ctx.lock();
    Ok(guard.update(key, updater).clone())
}

/// Returns the current value of a context key or initializes and stores a durable value.
pub fn ensure_context<T: Clone + Send + Sync + 'static>(
    key: &ContextKey<T>,
    create: impl FnOnce() -> T,
) -> ContextResult<T> {
    let ctx = load_context()?;
    let mut guard = ctx.lock();
    Ok(guard.ensure(key, create).clone())
}
