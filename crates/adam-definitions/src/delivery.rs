//! Receipt-bound accepted work exposed to authored definitions without a runtime dependency.
use crate::{BoxError, BoxFuture, BoxStream, CancelToken};
use adam_protocol::{
    AcceptedDeliveryReceipt, DeliveryReceipt, DeliveryResult, JsonValue, SessionStreamFact,
};
use std::sync::Arc;

/// Options for one independent observation. Aborting a read never cancels accepted work.
#[derive(Clone, Default)]
pub struct DeliveryReadOptions {
    pub signal: Option<CancelToken>,
}

/// Runtime-owned observation of one original receipt. Each call opens an independent read.
pub trait DeliveryBackend: Send + Sync {
    fn receipt(&self) -> &DeliveryReceipt;
    fn acknowledgement(&self) -> Option<&AcceptedDeliveryReceipt>;
    fn stream(
        &self,
        options: DeliveryReadOptions,
    ) -> BoxStream<'static, Result<SessionStreamFact, BoxError>>;
    fn result(
        &self,
        options: DeliveryReadOptions,
    ) -> BoxFuture<'_, Result<DeliveryResult<JsonValue>, BoxError>>;
}

/// Accepted work whose observations stay bound to the runtime-issued delivery receipt.
#[derive(Clone)]
pub struct Delivery {
    backend: Arc<dyn DeliveryBackend>,
}

impl std::fmt::Debug for Delivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Delivery")
            .field("receipt", self.receipt())
            .finish_non_exhaustive()
    }
}

impl Delivery {
    /// Wraps an observation backend; this does not accept new work or authorize its caller.
    pub fn from_backend(backend: Arc<dyn DeliveryBackend>) -> Result<Self, BoxError> {
        if !backend.receipt().is_valid() {
            return Err(adam_protocol::DeliveryReadError::ReceiptMismatch.into());
        }
        Ok(Self { backend })
    }
    pub fn receipt(&self) -> &DeliveryReceipt {
        self.backend.receipt()
    }
    pub fn acknowledgement(&self) -> Option<&AcceptedDeliveryReceipt> {
        self.backend.acknowledgement()
    }
    pub fn stream(
        &self,
        options: DeliveryReadOptions,
    ) -> BoxStream<'static, Result<SessionStreamFact, BoxError>> {
        self.backend.stream(options)
    }
    /// Decodes published data while keeping absent output distinct from a published JSON null.
    pub async fn result<T: serde::de::DeserializeOwned>(
        &self,
        options: DeliveryReadOptions,
    ) -> Result<DeliveryResult<T>, BoxError> {
        let raw = self.backend.result(options).await?;
        let data = raw.data.decode()?;
        Ok(DeliveryResult {
            session_id: raw.session_id,
            delivery_id: raw.delivery_id,
            outcome: raw.outcome,
            status: raw.status,
            session_ended: raw.session_ended,
            reply: raw.reply,
            data,
            interactions: raw.interactions,
            error: raw.error,
        })
    }
}

#[cfg(test)]
mod tests;
