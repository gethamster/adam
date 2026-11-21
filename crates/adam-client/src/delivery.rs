//! Reusable observations of one mandatory public delivery receipt.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use adam_protocol::delivery::{DeliveryReadError, DeliveryReceipt, DeliveryResult};
use adam_protocol::delivery_projection::{DeliveryProjection, DeliverySegment};
use futures::StreamExt;
use serde::de::DeserializeOwned;

use crate::delivery_stream::{
    DeliveryFactStream, DeliveryLineStream, DeliveryObservationError, DeliveryReadOptions,
    require_active,
};

pub(crate) type DeliveryReader =
    Arc<dyn Fn(DeliveryReadOptions) -> DeliveryLineStream + Send + Sync>;

/// Accepted work, with independent reusable readers rather than a single-consumer response.
#[derive(Clone)]
pub struct Delivery {
    receipt: DeliveryReceipt,
    reader: DeliveryReader,
    cursor: Option<Arc<AtomicU64>>,
}

impl Delivery {
    pub(crate) fn new(
        receipt: DeliveryReceipt,
        reader: DeliveryReader,
    ) -> Result<Self, DeliveryReadError> {
        if !receipt.is_valid() {
            return Err(DeliveryReadError::ReceiptMismatch);
        }
        Ok(Self {
            receipt,
            reader,
            cursor: None,
        })
    }

    pub(crate) fn with_cursor(mut self, cursor: Arc<AtomicU64>) -> Self {
        self.cursor = Some(cursor);
        self
    }

    pub fn receipt(&self) -> &DeliveryReceipt {
        &self.receipt
    }
    pub fn session_id(&self) -> &str {
        &self.receipt.session_id
    }
    pub fn delivery_id(&self) -> &str {
        &self.receipt.delivery_id
    }

    /// Reads the complete admitting commit through the complete settlement commit.
    /// Dropping or aborting this observation does not cancel the accepted work.
    pub fn stream(&self, options: DeliveryReadOptions) -> DeliveryFactStream {
        let mut source = (self.reader)(options.clone());
        let receipt = self.receipt.clone();
        let cursor = self.cursor.clone();
        Box::pin(async_stream::try_stream! {
            require_active(options.signal.as_ref())?;
            let mut segment = DeliverySegment::new(receipt);
            while let Some(read) = source.next().await {
                let read = read?;
                require_active(options.signal.as_ref())?;
                if let (Some(position), Some(line)) = (read.line, read.stored.as_ref()) {
                    if segment.observe_line(position, line)?.is_some() {
                        for fact in read.facts {
                            require_active(options.signal.as_ref())?;
                            if fact.meta.end_of_line && let Some(cursor) = &cursor { cursor.fetch_max(read.next_line, Ordering::SeqCst); }
                            yield fact;
                        }
                    }
                    if let Some(cursor) = &cursor { cursor.fetch_max(read.next_line, Ordering::SeqCst); }
                    if segment.is_complete() { return; }
                } else if let Some(cursor) = &cursor { cursor.fetch_max(read.next_line, Ordering::SeqCst); }
            }
            require_active(options.signal.as_ref())?;
            segment.finish()?;
        })
    }

    /// Projects only this delivery's actual owning turn and its complete terminal line.
    pub async fn result<T: DeserializeOwned>(
        &self,
        options: DeliveryReadOptions,
    ) -> Result<DeliveryResult<T>, DeliveryObservationError> {
        require_active(options.signal.as_ref())?;
        let mut source = (self.reader)(options.clone());
        let mut projection = DeliveryProjection::new(self.receipt.session_id.clone());
        let mut segment = DeliverySegment::new(self.receipt.clone());
        while let Some(read) = source.next().await {
            let read = read?;
            require_active(options.signal.as_ref())?;
            projection.apply_read(&read)?;
            if let Some(cursor) = &self.cursor {
                cursor.fetch_max(read.next_line, Ordering::SeqCst);
            }
            if let (Some(position), Some(line)) = (read.line, read.stored.as_ref()) {
                segment.observe_line(position, line)?;
                if segment.is_complete() {
                    return Ok(projection.result(&self.receipt)?);
                }
            }
        }
        require_active(options.signal.as_ref())?;
        segment.finish()?;
        Err(DeliveryReadError::Incomplete.into())
    }
}
