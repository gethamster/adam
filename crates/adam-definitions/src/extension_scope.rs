//! Immutable extension configuration ancestry carried by mounted callbacks.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::extension::BoundExtensionConfig;
use crate::{BoxFuture, BoxStream};
use futures_core::Stream;

#[derive(Clone)]
struct MountConfig {
    state_mount_id: String,
    namespace: String,
    package_namespace: String,
    config: BoundExtensionConfig,
}

/// A bundle-owned mount ancestry. Values never enter durable callback descriptors.
#[derive(Clone, Default)]
pub struct ExtensionConfigScope {
    mounts: Arc<Vec<MountConfig>>,
    state_owner: Option<String>,
}

thread_local! {
    static CURRENT: RefCell<Option<ExtensionConfigScope>> = const { RefCell::new(None) };
}

impl std::fmt::Debug for ExtensionConfigScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.mounts.iter().map(|m| &m.namespace))
            .finish()
    }
}

impl ExtensionConfigScope {
    /// Isolates compiler-time state declarations before runtime configuration is available.
    pub fn state_only(mount_id: String) -> Self {
        Self {
            mounts: Arc::new(Vec::new()),
            state_owner: Some(mount_id),
        }
    }

    /// Adds one validated mount to its enclosing ancestry without changing the parent scope.
    pub fn with_mount(
        &self,
        namespace: String,
        package_namespace: String,
        config: BoundExtensionConfig,
    ) -> Self {
        self.with_state_mount(namespace.clone(), namespace, package_namespace, config)
    }

    /// Adds a mount whose durable state identity is its logical path within its agent node.
    pub fn with_state_mount(
        &self,
        state_mount_id: String,
        namespace: String,
        package_namespace: String,
        config: BoundExtensionConfig,
    ) -> Self {
        let mut mounts = self.mounts.as_ref().clone();
        mounts.push(MountConfig {
            state_mount_id,
            namespace,
            package_namespace,
            config,
        });
        Self {
            mounts: Arc::new(mounts),
            state_owner: None,
        }
    }

    /// The innermost declaring mount's durable identity.
    pub fn state_mount_id(&self) -> Option<&str> {
        self.mounts
            .last()
            .map(|mount| mount.state_mount_id.as_str())
            .or(self.state_owner.as_deref())
    }

    /// Resolves the nearest enclosing mount of the requested package.
    pub fn for_package(&self, package: &str) -> Option<BoundExtensionConfig> {
        self.mounts
            .iter()
            .rev()
            .find(|m| m.config.package_name == package)
            .map(|m| m.config.clone())
    }

    /// Resolves an explicit mount namespace or its enclosing package namespace.
    pub fn for_namespace(&self, namespace: &str) -> Option<BoundExtensionConfig> {
        self.mounts
            .iter()
            .rev()
            .find(|m| m.namespace == namespace || m.package_namespace == namespace)
            .map(|m| m.config.clone())
    }

    /// Runs a synchronous callback in this ancestry, restoring the caller even during unwinding.
    pub fn run<T>(&self, callback: impl FnOnce() -> T) -> T {
        struct Restore(Option<ExtensionConfigScope>);
        impl Drop for Restore {
            fn drop(&mut self) {
                CURRENT.with(|current| {
                    current.replace(self.0.take());
                });
            }
        }
        let _restore = Restore(CURRENT.with(|current| current.replace(Some(self.clone()))));
        callback()
    }

    /// Scopes both callback construction and every future poll, including polls on other threads.
    pub fn call_future<'a, T: 'a>(
        &self,
        callback: impl FnOnce() -> BoxFuture<'a, T>,
    ) -> BoxFuture<'a, T> {
        Box::pin(ScopedFuture {
            future: Some(self.run(callback)),
            scope: self.clone(),
        })
    }

    /// Scopes every stream poll and cancellation, after the producing callback has returned.
    pub fn stream<'a, T: 'a>(&self, stream: BoxStream<'a, T>) -> BoxStream<'a, T> {
        Box::pin(ScopedStream {
            stream: Some(stream),
            scope: self.clone(),
        })
    }

    /// Returns the currently executing mounted callback's immutable ancestry.
    pub fn current() -> Option<Self> {
        CURRENT.with(|current| current.borrow().clone())
    }
}

struct ScopedFuture<'a, T> {
    future: Option<BoxFuture<'a, T>>,
    scope: ExtensionConfigScope,
}
impl<T> Future for ScopedFuture<'_, T> {
    type Output = T;
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<T> {
        let this = self.get_mut();
        this.scope.run(|| {
            this.future
                .as_mut()
                .expect("future exists until drop")
                .as_mut()
                .poll(context)
        })
    }
}
impl<T> Drop for ScopedFuture<'_, T> {
    fn drop(&mut self) {
        self.scope.run(|| drop(self.future.take()));
    }
}

struct ScopedStream<'a, T> {
    stream: Option<BoxStream<'a, T>>,
    scope: ExtensionConfigScope,
}
impl<T> Stream for ScopedStream<'_, T> {
    type Item = T;
    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();
        this.scope.run(|| {
            this.stream
                .as_mut()
                .expect("stream exists until drop")
                .as_mut()
                .poll_next(context)
        })
    }
}
impl<T> Drop for ScopedStream<'_, T> {
    fn drop(&mut self) {
        self.scope.run(|| drop(self.stream.take()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extension::BoundExtensionConfig;

    fn scope(value: &str) -> ExtensionConfigScope {
        ExtensionConfigScope::default().with_mount(
            value.into(),
            "package".into(),
            BoundExtensionConfig {
                package_name: "package".into(),
                config_json: serde_json::json!({"value":value}),
                config: Arc::new(()),
            },
        )
    }
    fn current() -> String {
        ExtensionConfigScope::current()
            .unwrap()
            .for_package("package")
            .unwrap()
            .config_json["value"]
            .as_str()
            .unwrap()
            .into()
    }

    #[test]
    fn nested_panics_restore_the_caller_scope() {
        scope("outer").run(|| {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                scope("inner").run(|| panic!("expected"))
            }));
            assert!(result.is_err());
            assert_eq!(current(), "outer");
        });
        assert!(ExtensionConfigScope::current().is_none());
    }

    #[test]
    fn alternating_stream_polls_and_cancellation_restore_their_mounts() {
        use futures::StreamExt;
        struct OnDrop(&'static str);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                assert_eq!(current(), self.0);
            }
        }
        fn stream(value: &'static str) -> BoxStream<'static, String> {
            let probe = OnDrop(value);
            scope(value).stream(Box::pin(futures::stream::poll_fn(move |_| {
                let _probe = &probe;
                Poll::Ready(Some(current()))
            })))
        }
        let mut east = stream("east");
        let mut west = stream("west");
        for _ in 0..2 {
            assert_eq!(futures::executor::block_on(east.next()).unwrap(), "east");
            assert!(ExtensionConfigScope::current().is_none());
            assert_eq!(futures::executor::block_on(west.next()).unwrap(), "west");
            assert!(ExtensionConfigScope::current().is_none());
        }
        drop(east);
        drop(west);
        assert!(ExtensionConfigScope::current().is_none());
    }

    #[test]
    fn future_polls_on_different_threads_retain_only_their_own_scope() {
        let mut first = true;
        let mut future = scope("bound").call_future(|| {
            assert_eq!(current(), "bound");
            Box::pin(std::future::poll_fn(move |cx| {
                assert_eq!(current(), "bound");
                if first {
                    first = false;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(current())
                }
            }))
        });
        future = std::thread::spawn(move || {
            let waker = futures::task::noop_waker();
            assert!(
                future
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            assert!(ExtensionConfigScope::current().is_none());
            future
        })
        .join()
        .unwrap();
        assert_eq!(
            std::thread::spawn(move || futures::executor::block_on(future))
                .join()
                .unwrap(),
            "bound"
        );
        assert!(ExtensionConfigScope::current().is_none());
    }
}
