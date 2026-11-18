//! The keyed value container and the ambient scope (`context/container.ts`).

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use indexmap::IndexMap;
use parking_lot::Mutex;

use crate::error::{ContextError, ContextResult};
use crate::key::{ContextKey, ContextReader, ContextReaderExt, StoredValue};
use crate::keys::{LOCAL_DEV_REQUEST_KEY, LocalDevRequestProvenance};

/// Keyed value container that backs one eve execution scope.
///
/// Durable values are serialized across workflow steps and turns. Virtual values are rebuilt each
/// step by context providers and are never serialized.
#[derive(Default)]
pub struct ContextContainer {
    durable: IndexMap<String, StoredValue>,
    virtual_values: IndexMap<String, StoredValue>,
}

impl std::fmt::Debug for ContextContainer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContextContainer")
            .field("durable", &self.durable.keys().collect::<Vec<_>>())
            .field("virtual", &self.virtual_values.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl ContextReader for ContextContainer {
    fn get_erased(&self, name: &str) -> Option<&(dyn Any + Send + Sync)> {
        self.virtual_values
            .get(name)
            .or_else(|| self.durable.get(name))
            .map(|value| value.as_ref())
    }
}

impl ContextContainer {
    /// A fresh container. Verified local development provenance is inherited from the ambient
    /// context, when one is active.
    pub fn new() -> Self {
        let inherited =
            current_context().and_then(|ctx| ctx.lock().get(&LOCAL_DEV_REQUEST_KEY).cloned());
        Self::with_local_dev_request(inherited)
    }

    pub fn with_local_dev_request(local_dev_request: Option<LocalDevRequestProvenance>) -> Self {
        let mut container = Self::default();
        if let Some(provenance) = local_dev_request {
            container.set(&LOCAL_DEV_REQUEST_KEY, provenance);
        }
        container
    }

    pub fn local_dev_request(&self) -> Option<&LocalDevRequestProvenance> {
        self.get(&LOCAL_DEV_REQUEST_KEY)
    }

    /// Forks the current value slots for an isolated execution scope.
    /// Shared capabilities retain their handles; replacing a slot cannot change the parent scope.
    pub fn fork(&self) -> Self {
        Self {
            durable: self.durable.clone(),
            virtual_values: self.virtual_values.clone(),
        }
    }

    /// Sets the durable value of a key.
    pub fn set<T: Send + Sync + 'static>(&mut self, key: &ContextKey<T>, value: T) -> &T {
        self.set_erased(key.name(), Arc::new(value));
        self.durable[key.name()]
            .downcast_ref::<T>()
            .expect("just stored")
    }

    /// Sets the durable value from an updater that receives the current value.
    pub fn update<T: Send + Sync + 'static>(
        &mut self,
        key: &ContextKey<T>,
        updater: impl FnOnce(Option<&T>) -> T,
    ) -> &T {
        let next = updater(self.get(key));
        self.set(key, next)
    }

    /// Returns the current value or initializes and stores a durable value when unset.
    pub fn ensure<T: Send + Sync + 'static>(
        &mut self,
        key: &ContextKey<T>,
        create: impl FnOnce() -> T,
    ) -> &T {
        if !self.has(key) {
            let value = create();
            self.set(key, value);
        }
        self.get(key).expect("present")
    }

    /// Removes a durable or step-local value from the context.
    pub fn delete<T: Send + Sync + 'static>(&mut self, key: &ContextKey<T>) -> bool {
        let deleted_durable = self.durable.shift_remove(key.name()).is_some();
        let deleted_virtual = self.virtual_values.shift_remove(key.name()).is_some();
        deleted_durable || deleted_virtual
    }

    /// Clears all step-local provider values. The runtime calls this before rebuilding context
    /// providers for a new step.
    pub fn clear_virtual_context(&mut self) {
        self.virtual_values.clear();
    }

    /// Stores a step-local provider value that shadows the durable value and is never serialized.
    pub fn set_virtual_context<T: Send + Sync + 'static>(&mut self, key: &ContextKey<T>, value: T) {
        self.virtual_values
            .insert(key.name().to_string(), Arc::new(value));
    }

    /// Iterates all durable key/value pairs currently stored in the context.
    pub fn entries(&self) -> impl Iterator<Item = (&str, &StoredValue)> {
        self.durable
            .iter()
            .map(|(name, value)| (name.as_str(), value))
    }

    /// Whether the key has a durable value (ignoring virtual shadows).
    pub fn has_durable(&self, name: &str) -> bool {
        self.durable.contains_key(name)
    }

    /// Whether any value (durable or virtual) is stored under `name`.
    pub fn get_erased_name(&self, name: &str) -> bool {
        self.get_erased(name).is_some()
    }

    pub(crate) fn set_erased(&mut self, name: &str, value: StoredValue) {
        self.durable.insert(name.to_string(), value);
    }

    /// A cloned view of a durable or virtual value.
    pub fn get_cloned<T: Clone + Send + Sync + 'static>(&self, key: &ContextKey<T>) -> Option<T> {
        self.get(key).cloned()
    }
}

/// The active container shared by everything running in one scope.
pub type SharedContext = Arc<Mutex<ContextContainer>>;

pub fn share(container: ContextContainer) -> SharedContext {
    Arc::new(Mutex::new(container))
}

thread_local! {
    static CURRENT: RefCell<Vec<SharedContext>> = const { RefCell::new(Vec::new()) };
}

/// Returns the active context, when one is in scope on this thread/task.
pub fn current_context() -> Option<SharedContext> {
    CURRENT.with(|stack| stack.borrow().last().cloned())
}

/// Returns the active context, erroring when called outside a managed scope.
pub fn load_context() -> ContextResult<SharedContext> {
    current_context().ok_or_else(|| {
        ContextError::new(
            "No active eve context. Call this function only from authored runtime code such as tools, steps, and model callbacks.",
        )
    })
}

/// Runs a synchronous closure with `ctx` as the active context.
pub fn with_context<R>(ctx: &SharedContext, f: impl FnOnce() -> R) -> R {
    let _guard = ScopeGuard::enter(ctx.clone());
    f()
}

struct ScopeGuard;

impl ScopeGuard {
    fn enter(ctx: SharedContext) -> Self {
        CURRENT.with(|stack| stack.borrow_mut().push(ctx));
        ScopeGuard
    }
}

impl Drop for ScopeGuard {
    fn drop(&mut self) {
        CURRENT.with(|stack| {
            stack.borrow_mut().pop();
        });
    }
}

pin_project_lite::pin_project! {
    /// A future that runs with a fixed active context on every poll (the `AsyncLocalStorage.run`
    /// equivalent). The context follows the future across executors and threads.
    pub struct Scoped<F> {
        ctx: SharedContext,
        #[pin]
        future: F,
    }
}

impl<F: Future> Future for Scoped<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _guard = ScopeGuard::enter(this.ctx.clone());
        this.future.poll(cx)
    }
}

/// Wraps `future` so `ctx` is the active context whenever it is polled.
pub fn scoped<F: Future>(ctx: SharedContext, future: F) -> Scoped<F> {
    Scoped { ctx, future }
}
