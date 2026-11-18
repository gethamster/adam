//! JSON observations retained by a definition, with runtime-owned lifetime and restoration.

use crate::context::CancelToken;
use crate::{BoxError, BoxFuture};
use adam_protocol::JsonValue;
use std::sync::Arc;

/// Stable external-operation identity for one session, definition and canonical memo key.
#[derive(Clone, Debug)]
pub struct MemoOccurrence {
    pub idempotency_key: String,
    pub abort: CancelToken,
}
pub type MemoProducer =
    Box<dyn FnOnce(MemoOccurrence) -> BoxFuture<'static, Result<JsonValue, BoxError>> + Send>;

/// Object-safe runtime implementation; the authored handle never serializes this capability.
pub trait DynamicMemoAccess: Send + Sync {
    fn get_or_init(
        &self,
        key: JsonValue,
        producer: MemoProducer,
    ) -> BoxFuture<'_, Result<JsonValue, BoxError>>;
}

#[derive(Clone)]
pub struct DynamicMemo(Arc<dyn DynamicMemoAccess>);
impl DynamicMemo {
    pub fn new(access: Arc<dyn DynamicMemoAccess>) -> Self {
        Self(access)
    }
    /// Reuses JSON for this key; only observations used by the latest successful evaluation remain.
    pub fn get_or_init<F, Fut>(
        &self,
        key: JsonValue,
        producer: F,
    ) -> BoxFuture<'_, Result<JsonValue, BoxError>>
    where
        F: FnOnce(MemoOccurrence) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<JsonValue, BoxError>> + Send + 'static,
    {
        self.0.get_or_init(
            key,
            Box::new(move |occurrence| Box::pin(producer(occurrence))),
        )
    }
}
impl std::fmt::Debug for DynamicMemo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicMemo").finish_non_exhaustive()
    }
}
