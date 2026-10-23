//! Preserve turn cancellation when exposing an optional narrowed filesystem capability.

use std::sync::Arc;

use adam_definitions::context::CancelToken;
use adam_definitions::sandbox_filesystem::{SandboxFileOps, SandboxFileSystem, SandboxPathPolicy};
use adam_definitions::{BoxError, BoxFuture};

pub(crate) struct AbortBoundFileSystem {
    pub(crate) inner: Arc<dyn SandboxFileSystem>,
    pub(crate) abort: CancelToken,
}

impl SandboxFileSystem for AbortBoundFileSystem {
    fn restrict(
        &self,
        policy: SandboxPathPolicy,
        abort: Vec<CancelToken>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxFileOps>, BoxError>> {
        let token = CancelToken::any(std::iter::once(self.abort.clone()).chain(abort));
        Box::pin(async move {
            ensure_active(&token)?;
            // The provider receives the combined token and must retain/check it at every
            // later narrowed filesystem effect, including operations after this call returns.
            self.inner.restrict(policy, vec![token]).await
        })
    }
}

/// Gate before calling a backend: forwarding an already-cancelled token is insufficient
/// when a provider starts effects before it first polls that token.
pub(crate) fn ensure_active(token: &CancelToken) -> Result<(), BoxError> {
    if token.is_cancelled() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "sandbox operation was cancelled before admission",
        )
        .into());
    }
    Ok(())
}
